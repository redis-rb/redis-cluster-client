# frozen_string_literal: true

require 'redis_client'
require 'redis_client/circuit_breaker'
require 'redis_client/cluster/command'
require 'redis_client/cluster/errors'
require 'redis_client/cluster/key_slot_converter'
require 'redis_client/cluster/node'
require 'redis_client/cluster/node_key'
require 'redis_client/cluster/noop_command_builder'
require 'redis_client/cluster/transaction'
require 'redis_client/cluster/optimistic_locking'
require 'redis_client/cluster/pipeline'
require 'redis_client/cluster/error_identification'
require 'redis_client/cluster/router/routing_table'

class RedisClient
  class Cluster
    class Router
      ZERO_CURSOR_FOR_SCAN = '0'
      TSF = ->(f, x) { f.nil? ? x : f.call(x) }.curry
      private_constant :ZERO_CURSOR_FOR_SCAN, :TSF

      attr_reader :config

      def initialize(config, concurrent_worker, pool: nil, **kwargs)
        @config = config
        @dedicated_actions = RoutingTable.build(config.command_routings)
        @concurrent_worker = concurrent_worker
        @pool = pool
        @client_kwargs = kwargs
        @node = ::RedisClient::Cluster::Node.new(concurrent_worker, config: config, pool: pool, **kwargs)
        @node.try_reload!
        @command = ::RedisClient::Cluster::Command.load(@node.replica_clients.shuffle, slow_command_timeout: config.slow_command_timeout)
        @command_builder = @config.command_builder
      rescue ::RedisClient::Cluster::InitialSetupError => e
        e.with_config(config)
        raise
      end

      def send_command(method, command, *args, &block) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        action = @dedicated_actions[command.first]
        return send_command_by_spec(method, command, args, &block) if action.nil?

        send_command_by_action(action, method, command, args, &block)
      rescue ::RedisClient::CircuitBreaker::OpenCircuitError, ::RedisClient::CheckoutTimeoutError
        raise
      rescue ::RedisClient::Cluster::Node::ReloadNeeded
        renew_cluster_state
        raise ::RedisClient::Cluster::NodeMightBeDown.new.with_config(@config)
      rescue ::RedisClient::ConnectionError
        renew_cluster_state
        raise
      rescue ::RedisClient::CommandError => e
        renew_cluster_state if e.message.start_with?('CLUSTERDOWN')
        raise
      rescue ::RedisClient::Cluster::ErrorCollection => e
        e.with_config(@config)
        raise if e.errors.any?(::RedisClient::CircuitBreaker::OpenCircuitError)

        renew_cluster_state if e.errors.values.any? do |err|
          next false if err.is_a?(::RedisClient::CheckoutTimeoutError)
          next false if ::RedisClient::Cluster::ErrorIdentification.identifiable?(err) && @node.none? { |c| ::RedisClient::Cluster::ErrorIdentification.client_owns_error?(err, c) }

          err.message.start_with?('CLUSTERDOWN') || err.is_a?(::RedisClient::ConnectionError)
        end

        raise
      end

      # @see https://redis.io/docs/reference/cluster-spec/#redirection-and-resharding Redirection and resharding
      def assign_node_and_send_command(method, command, args, retry_count: 3, cmd_spec: nil, &block)
        node = assign_node(command, cmd_spec: cmd_spec)
        send_command_to_node(node, method, command, args, retry_count: retry_count, &block)
      end

      def send_command_to_node(node, method, command, args, retry_count: 3, &block)
        handle_redirection(node, command, retry_count: retry_count) do |on_node|
          if args.empty?
            # prevent memory allocation for variable-length args
            on_node.public_send(method, command, &block)
          else
            on_node.public_send(method, *args, command, &block)
          end
        end
      end

      def handle_redirection(node, command, retry_count:) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        asking = false
        begin
          if asking
            node.with do |client|
              client.call('asking')
              yield client
            end
          else
            yield node
          end
        rescue ::RedisClient::CircuitBreaker::OpenCircuitError, ::RedisClient::CheckoutTimeoutError
          raise
        rescue ::RedisClient::CommandError => e
          raise unless ::RedisClient::Cluster::ErrorIdentification.client_owns_error?(e, node)

          retry_count -= 1
          asking = false
          if e.message.start_with?('MOVED')
            node = assign_redirection_node(e.message)
            retry if retry_count >= 0
          elsif e.message.start_with?('ASK')
            node = assign_asking_node(e.message)
            asking = true
            retry if retry_count >= 0
          elsif e.message.start_with?('CLUSTERDOWN')
            renew_cluster_state
            retry if retry_count >= 0
          end

          raise
        rescue ::RedisClient::ConnectionError => e
          raise unless ::RedisClient::Cluster::ErrorIdentification.client_owns_error?(e, node)

          renew_cluster_state
          raise if command.nil? || command.empty?

          retry_count -= 1
          raise if retry_count < 0

          # Find the node to use for this command - if this fails for some reason, though, re-use
          # the old node.
          begin
            node = find_node(find_node_key(command))
          rescue StandardError
            raise e
          end

          asking = false
          retry
        end
      end

      def scan(command, seed: nil, cursor_index: 1) # rubocop:disable Metrics/AbcSize
        command[cursor_index] = ZERO_CURSOR_FOR_SCAN if command.size == cursor_index
        input_cursor = Integer(command[cursor_index])

        client_index = input_cursor % 256
        raw_cursor = input_cursor >> 8

        clients = @node.clients_for_scanning(seed: seed)

        client = clients[client_index]
        return [ZERO_CURSOR_FOR_SCAN, []] unless client

        command[cursor_index] = raw_cursor.to_s

        result_cursor, result_keys = client.call_v(command)
        result_cursor = Integer(result_cursor)

        client_index += 1 if result_cursor == 0

        [((result_cursor << 8) + client_index).to_s, result_keys]
      rescue ::RedisClient::CheckoutTimeoutError
        raise
      rescue ::RedisClient::ConnectionError
        renew_cluster_state
        raise
      end

      def scan_single_key(command, arity:, &block)
        node = assign_node(command)
        loop do
          cursor, values = handle_redirection(node, nil, retry_count: 3) { |n| n.call_v(command) }
          command[2] = cursor
          arity < 2 ? values.each(&block) : values.each_slice(arity, &block)
          break if cursor == ZERO_CURSOR_FOR_SCAN
        end
      end

      def assign_node(command, cmd_spec: nil)
        handle_node_reload_error do
          node_key = find_node_key(command, cmd_spec: cmd_spec)
          @node.find_by(node_key)
        end
      end

      def find_node_key_by_key(key, seed: nil, primary: false)
        if key && !key.empty?
          slot = ::RedisClient::Cluster::KeySlotConverter.convert(key)
          node_key = primary ? @node.find_node_key_of_primary(slot) : @node.find_node_key_of_replica(slot, seed: seed)
          if node_key.nil?
            renew_cluster_state
            raise ::RedisClient::Cluster::NodeMightBeDown.new.with_config(@config)
          end
          node_key
        else
          primary ? @node.any_primary_node_key(seed: seed) : @node.any_replica_node_key(seed: seed)
        end
      end

      def find_primary_node_by_slot(slot)
        handle_node_reload_error do
          node_key = @node.find_node_key_of_primary(slot)
          @node.find_by(node_key)
        end
      end

      def find_node_key(command, seed: nil, cmd_spec: nil)
        cmd_spec = @command.get_spec(command) if cmd_spec.nil?
        find_node_key_by_key(
          cmd_spec&.extract_first_key(command),
          seed: seed,
          primary: cmd_spec&.should_send_to_primary?
        )
      end

      def find_primary_node_key(command)
        key = @command.get_spec(command)&.extract_first_key(command)
        return unless key&.size&.> 0

        find_node_key_by_key(key, primary: true)
      end

      def find_slot(command)
        find_slot_by_key(@command.get_spec(command)&.extract_first_key(command))
      end

      def find_slot_by_key(key)
        return if key.nil? || key.empty?

        ::RedisClient::Cluster::KeySlotConverter.convert(key)
      end

      def find_node(node_key)
        handle_node_reload_error { @node.find_by(node_key) }
      end

      def command_exists?(name)
        @command.exists?(name)
      end

      def assign_redirection_node(err_msg)
        _, slot, node_key = err_msg.split
        # A MOVED to anything but a known primary means the map is behind; the reload is throttled by the jitter.
        renew_cluster_state unless @node.primary_node_key?(node_key)
        node = handle_node_reload_error { @node.find_or_connect(node_key) }
        @node.update_slot(slot.to_i, node_key)
        node
      end

      def assign_asking_node(err_msg)
        _, _, node_key = err_msg.split
        handle_node_reload_error { @node.find_or_connect(node_key) }
      end

      def node_keys
        @node.node_keys
      end

      def renew_cluster_state
        @node.try_reload!
      rescue ::RedisClient::Cluster::InitialSetupError
        # ignore
      end

      def close
        @node.each(&:close)
      end

      private

      # Follows the command tips which the server reports, or the routing by the key.
      def send_command_by_spec(method, command, args, &block)
        cmd_spec = @command.get_spec(command)
        action = find_policy_action(cmd_spec)
        return assign_node_and_send_command(method, command, args, cmd_spec: cmd_spec, &block) if action.nil?

        send_command_by_action(action, method, command, args, &block)
      end

      def send_command_by_action(action, method, command, args, &block)
        return send(action.method_name, method, command, args, &block) if action.reply_transformer.nil?

        reply = send(action.method_name, method, command, args)
        action.reply_transformer.call(reply).then(&TSF.call(block))
      end

      def find_policy_action(cmd_spec)
        return if cmd_spec.nil?

        request_policy = cmd_spec.request_policy
        return if request_policy.nil?

        RoutingTable.find_policy_action(request_policy, cmd_spec.response_policy)
      end

      def send_command_to_all_nodes(method, command, args, &block)
        @node.call_all(method, command, args, &block)
      end

      def send_command_to_primaries(method, command, args, &block)
        @node.call_primaries(method, command, args, &block)
      end

      def send_command_to_all_nodes_leniently(method, command, args, &block)
        @node.call_all_leniently(method, command, args, &block)
      end

      def send_command_to_primaries_leniently(method, command, args, &block)
        @node.call_primaries_leniently(method, command, args, &block)
      end

      def send_command_to_replicas(method, command, args, &block)
        @node.call_replicas(method, command, args, &block)
      end

      def send_ping_command(method, command, args, &block)
        @node.send_ping(method, command, args, &block)
      end

      def send_scan_command(_method, command, _args, &_block)
        scan(command, seed: 1)
      end

      def fail_not_supported_command(_method, command, _args, &_block)
        raise ::RedisClient::Cluster::OrchestrationCommandNotSupported.from_command(command.first).with_config(@config)
      end

      def fail_keyless_command(_method, command, _args, &_block)
        raise ::RedisClient::Cluster::AmbiguousNodeError.from_command(command.first).with_config(@config)
      end

      def send_wait_command(method, command, args, retry_count: 1, &block) # rubocop:disable Metrics/AbcSize
        @node.call_primaries(method, command, args).select { |r| r.is_a?(Integer) }.sum.then(&TSF.call(block))
      rescue ::RedisClient::Cluster::ErrorCollection => e
        raise if e.errors.any?(::RedisClient::CircuitBreaker::OpenCircuitError)
        raise if retry_count <= 0
        raise if e.errors.values.none? { |err| err.message.include?('WAIT cannot be used with replica instances') }

        renew_cluster_state
        retry_count -= 1
        retry
      end

      def send_config_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize
        if command[1].casecmp('resetstat').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('rewrite').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('set').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        else
          assign_node(command).public_send(method, *args, command, &block)
        end
      end

      def send_bless_command(method, command, args, &block)
        if command[1].casecmp('scan').zero?
          scan(command, seed: 1, cursor_index: 2).then(&TSF.call(block))
        else
          # The other subcommands keep the default routing with the redirection handling.
          send_command_by_spec(method, command, args, &block)
        end
      end

      def send_memory_command(method, command, args, &block)
        if command[1].casecmp('stats').zero?
          @node.call_all(method, command, args, &block)
        elsif command[1].casecmp('purge').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        else
          # The other subcommands keep the default routing with the redirection handling.
          send_command_by_spec(method, command, args, &block)
        end
      end

      def send_client_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize
        if command[1].casecmp('list').zero?
          @node.call_all(method, command, args, &block).flatten
        elsif command[1].casecmp('pause').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('unpause').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('reply').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('setname').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        else
          # The other subcommands keep the default routing with the command tips.
          send_command_by_spec(method, command, args, &block)
        end
      end

      def send_cluster_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        if command[1].casecmp('keyslot').zero? ||
           command[1].casecmp('info').zero? ||
           command[1].casecmp('nodes').zero? ||
           command[1].casecmp('slots').zero? ||
           command[1].casecmp('shards').zero? ||
           command[1].casecmp('count-failure-reports').zero? ||
           command[1].casecmp('slaves').zero? ||
           command[1].casecmp('replicas').zero? ||
           command[1].casecmp('myid').zero? ||
           command[1].casecmp('myshardid').zero? ||
           command[1].casecmp('links').zero?
          assign_node(command).public_send(method, *args, command, &block)
        elsif command[1].casecmp('slot-stats').zero?
          # Each primary replies with the statistics of its own slots only.
          @node.call_primaries(method, command, args).flatten(1).then(&TSF.call(block))
        elsif command[1].casecmp('saveconfig').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('countkeysinslot').zero? || command[1].casecmp('getkeysinslot').zero?
          handle_node_reload_error do
            node_key = @node.find_node_key_of_replica(command[2]) || @node.any_replica_node_key
            @node.find_by(node_key).public_send(method, *args, command, &block)
          end
        else
          fail_not_supported_command(method, command, args, &block)
        end
      end

      def send_script_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        if command[1].casecmp('debug').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('kill').zero?
          # The primaries without any running script reply with the NOTBUSY error.
          @node.call_primaries_leniently(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('flush').zero?
          # The redis 7.0 or later doesn't propagate the scripts to the replicas.
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('load').zero?
          @node.call_all(method, command, args).first.then(&TSF.call(block))
        elsif command[1].casecmp('exists').zero?
          @node.call_all(method, command, args).transpose.map { |arr| arr.any?(&:zero?) ? 0 : 1 }.then(&TSF.call(block))
        else
          # The other subcommands keep the default routing with the redirection handling.
          send_command_by_spec(method, command, args, &block)
        end
      end

      def send_pubsub_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        if command[1].casecmp('channels').zero?
          @node.call_all(method, command, args).flatten.uniq.sort_by(&:to_s).then(&TSF.call(block))
        elsif command[1].casecmp('shardchannels').zero?
          @node.call_replicas(method, command, args).flatten.uniq.sort_by(&:to_s).then(&TSF.call(block))
        elsif command[1].casecmp('numpat').zero?
          @node.call_all(method, command, args).select { |e| e.is_a?(Integer) }.sum.then(&TSF.call(block))
        elsif command[1].casecmp('numsub').zero?
          @node.call_all(method, command, args).reject(&:empty?).map { |e| Hash[*e] }
               .reduce({}) { |a, e| a.merge(e) { |_, v1, v2| v1 + v2 } }.then(&TSF.call(block))
        elsif command[1].casecmp('shardnumsub').zero?
          @node.call_replicas(method, command, args).reject(&:empty?).map { |e| Hash[*e] }
               .reduce({}) { |a, e| a.merge(e) { |_, v1, v2| v1 + v2 } }.then(&TSF.call(block))
        else
          assign_node(command).public_send(method, *args, command, &block)
        end
      end

      def send_watch_command(_method, command, _args, &_block)
        unless block_given?
          msg = 'A block required. And you need to use the block argument as a client for the transaction.'
          raise ::RedisClient::Cluster::Transaction::ConsistencyError.new(msg).with_config(@config)
        end

        ::RedisClient::Cluster::OptimisticLocking.new(self).watch(command[1..]) do |c, slot, asking|
          transaction = ::RedisClient::Cluster::Transaction.new(
            self, @command_builder, node: c, slot: slot, asking: asking
          )
          yield transaction
          transaction.execute
        end
      end

      def send_multiple_keys_command(method, command, args, &block) # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/PerceivedComplexity
        # This implementation prioritizes performance over readability.
        cmd = command.first
        if cmd.casecmp('mget').zero?
          single_key_cmd = 'get'
          keys_step = 1
        elsif cmd.casecmp('mset').zero?
          single_key_cmd = 'set'
          keys_step = 2
        elsif cmd.casecmp('del').zero? || cmd.casecmp('unlink').zero? || cmd.casecmp('exists').zero? || cmd.casecmp('touch').zero?
          single_key_cmd = cmd
          keys_step = 1
        else
          raise NotImplementedError, cmd
        end

        if command.size <= keys_step + 1 ||
           (command.size - 1) % keys_step != 0 ||
           ::RedisClient::Cluster::KeySlotConverter.hash_tag_included?(command[1])
          # An odd number of MSET arguments goes as is, so the server rejects it before any key is written.
          return assign_node_and_send_command(method, command, args, &block)
        end

        # The command has already been built, so the pipeline must not build it again.
        # The pipeline keeps each command array as is, so each one must be a new array.
        pipeline = ::RedisClient::Cluster::Pipeline.new(
          self,
          ::RedisClient::Cluster::NoopCommandBuilder,
          @concurrent_worker,
          exception: true,
          seed: Random.new_seed
        )

        i = 1
        size = command.size
        if keys_step == 1
          while i < size
            pipeline.call_v([single_key_cmd, command[i]])
            i += 1
          end
        else
          while i < size
            pipeline.call_v([single_key_cmd, command[i], command[i + 1]])
            i += 2
          end
        end

        replies = pipeline.execute
        result = if cmd.casecmp('mget').zero?
                   replies
                 elsif cmd.casecmp('mset').zero?
                   replies.first
                 else
                   replies.sum
                 end
        block_given? ? yield(result) : result
      end

      def handle_node_reload_error(retry_count: 1)
        yield
      rescue ::RedisClient::Cluster::Node::ReloadNeeded
        raise ::RedisClient::Cluster::NodeMightBeDown.new.with_config(@config) if retry_count <= 0

        renew_cluster_state
        retry_count -= 1
        retry
      end
    end
  end
end
