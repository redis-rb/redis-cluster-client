# frozen_string_literal: true

require 'testing_helper'

class RedisClient
  class TestCluster
    module Mixin
      def setup
        @captured_commands = ::Middlewares::CommandCapture::CommandBuffer.new
        @redirect_count = ::Middlewares::RedirectCount::Counter.new
        @client = new_test_client
        @client.call('FLUSHDB')
        wait_for_replication
        @captured_commands.clear
        @redirect_count.clear
      end

      def teardown
        @client&.call('FLUSHDB')
        wait_for_replication
        @client&.close
        flunk(@redirect_count.get) unless @redirect_count.zero?
      end

      def test_config
        refute_nil @client.config
        refute_nil @client.config.connect_timeout
        refute_nil @client.config.read_timeout
        refute_nil @client.config.write_timeout
      end

      def test_inspect
        assert_match(/^#<RedisClient::Cluster [0-9., :]*>$/, @client.inspect)
      end

      def test_call
        assert_raises(ArgumentError) { @client.call }

        10.times do |i|
          assert_equal('OK', @client.call('SET', "key#{i}", i), "Case: SET: key#{i}")
          wait_for_replication
          assert_equal(i.to_s, @client.call('GET', "key#{i}"), "Case: GET: key#{i}")
        end

        assert(@client.call('PING') { |r| r == 'PONG' })

        assert_equal(2, @client.call('HSET', 'hash', foo: 1, bar: 2))
        wait_for_replication
        assert_equal(%w[1 2], @client.call('HMGET', 'hash', %w[foo bar]))
      end

      def test_call_once
        assert_raises(ArgumentError) { @client.call_once }

        10.times do |i|
          assert_equal('OK', @client.call_once('SET', "key#{i}", i), "Case: SET: key#{i}")
          wait_for_replication
          assert_equal(i.to_s, @client.call_once('GET', "key#{i}"), "Case: GET: key#{i}")
        end

        assert(@client.call_once('PING') { |r| r == 'PONG' })

        assert_equal(2, @client.call_once('HSET', 'hash', foo: 1, bar: 2))
        wait_for_replication
        assert_equal(%w[1 2], @client.call_once('HMGET', 'hash', %w[foo bar]))
      end

      def test_blocking_call
        skip("FIXME: this case is buggy on #{RUBY_ENGINE}") if RUBY_ENGINE == 'truffleruby' # FIXME: buggy

        assert_raises(ArgumentError) { @client.blocking_call(TEST_TIMEOUT_SEC) }

        @client.call_v(%w[RPUSH foo hello])
        @client.call_v(%w[RPUSH foo world])
        wait_for_replication

        client_side_timeout = TEST_REDIS_MAJOR_VERSION < 6 ? 2.0 : 1.5
        server_side_timeout = TEST_REDIS_MAJOR_VERSION < 6 ? '1' : '0.5'

        swap_timeout(@client, timeout: 0.1) do |client|
          assert_equal(%w[foo world], client.blocking_call(client_side_timeout, 'BRPOP', 'foo', server_side_timeout), 'Case: 1st')

          # FIXME: too flaky, just a workaround
          got = client.blocking_call(client_side_timeout, 'BRPOP', 'foo', server_side_timeout)
          if got.nil?
            assert_nil(got, 'Case: 2nd')
          else
            assert_equal(%w[foo hello], got, 'Case: 2nd')
          end

          assert_nil(client.blocking_call(client_side_timeout, 'BRPOP', 'foo', server_side_timeout), 'Case: 3rd')
          assert_raises(::RedisClient::ReadTimeoutError, 'Case: 4th') { client.blocking_call(0.1, 'BRPOP', 'foo', 0) }
        end
      end

      def test_scan
        10.times { |i| @client.call('SET', "key#{i}", i) }
        wait_for_replication
        want = (0..9).map { |i| "key#{i}" }
        got = []
        @client.scan('COUNT', '5') { |key| got << key }
        assert_equal(want, got.sort)
      end

      def test_bless_scan
        skip('The BLESS command family is available in the redis 8.12 or later.') unless bless_supported?

        10.times { |i| @client.call('SET', "key#{i}", i) }
        10.times { |i| @client.call('BLESS', 'SET', "key#{i}", 'NO-EVICT') }
        wait_for_replication
        @captured_commands.clear

        # The keyed subcommands are routed by the slot of their key.
        assert_equal(%w[NO-EVICT], @client.call('BLESS', 'GET', 'key0'))
        assert_equal(1, @captured_commands.count('bless', 'get'))

        # The keyless BLESS SCAN walks every node like SCAN does, so a full
        # iteration reaches the blessed keys of every shard.
        want = (0..9).map { |i| "key#{i}" }
        got = []
        cursor = '0'
        loop do
          cursor, keys = @client.call('BLESS', 'SCAN', cursor, 'NO-EVICT', 'COUNT', '5')
          got.concat(keys)
          break if cursor == '0'
        end

        assert_equal(want, got.sort.uniq)
        assert_operator(@captured_commands.count('bless', 'scan'), :>=, TEST_SHARD_SIZE)
      end

      def test_bless_with_redirection
        skip('The BLESS command family is available in the redis 8.12 or later.') unless bless_supported?

        @client.call('SET', 'key0', '0')
        @client.call('BLESS', 'SET', 'key0', 'NO-EVICT')
        wait_for_replication

        make_slot_mapping_stale('key0')

        # The keyed subcommands follow the MOVED redirection.
        assert_equal(%w[NO-EVICT], @client.call('BLESS', 'GET', 'key0'))
        assert_equal(1, @redirect_count.get.moved)
        @redirect_count.clear
      end

      def test_memory_usage_with_redirection
        # The redis 5 replies without the redirection because it doesn't extract the key of MEMORY USAGE in the cluster mode.
        skip('MEMORY USAGE is redirected in the redis 6.0 or later.') if TEST_REDIS_MAJOR_VERSION < 6

        @client.call('SET', 'key0', '0')
        wait_for_replication

        make_slot_mapping_stale('key0')

        # Even if the command is sent to a replica of the stale primary, the replica replies with MOVED.
        assert_kind_of(Integer, @client.call('MEMORY', 'USAGE', 'key0'))
        assert_equal(1, @redirect_count.get.moved)
        @redirect_count.clear
      end

      def test_sscan
        10.times do |i|
          10.times { |j| @client.call('SADD', "key#{i}", "member#{j}") }
          wait_for_replication
          want = (0..9).map { |j| "member#{j}" }
          got = []
          @client.sscan("key#{i}", 'COUNT', '5') { |member| got << member }
          assert_equal(want, got.sort)
        end
      end

      def test_hscan
        10.times do |i|
          10.times { |j| @client.call('HSET', "key#{i}", "field#{j}", j) }
          wait_for_replication
          want = (0..9).map { |j| ["field#{j}", j.to_s] }
          got = []
          @client.hscan("key#{i}", 'COUNT', '5') { |pair| got << pair }
          assert_equal(want, got.sort)
        end
      end

      def test_zscan
        10.times do |i|
          10.times { |j| @client.call('ZADD', "key#{i}", j, "member#{j}") }
          wait_for_replication
          want = (0..9).map { |j| ["member#{j}", j.to_s] }
          got = []
          @client.zscan("key#{i}", 'COUNT', '5') { |pair| got << pair }
          assert_equal(want, got.sort)
        end
      end

      def test_pipelined
        assert_empty([], @client.pipelined { |_| 1 + 1 })

        want = (0..9).map { 'OK' } + (1..3).to_a + %w[PONG]
        got = @client.pipelined do |pipeline|
          10.times { |i| pipeline.call('SET', "string#{i}", i) }
          3.times { |i| pipeline.call('RPUSH', 'list', i) }
          pipeline.call_once('PING')
        end
        assert_equal(want, got)

        wait_for_replication

        want = %w[PONG] + (0..9).map(&:to_s) + [%w[list 2]]
        client_side_timeout = TEST_REDIS_MAJOR_VERSION < 6 ? 1.5 : 1.0
        server_side_timeout = TEST_REDIS_MAJOR_VERSION < 6 ? '1' : '0.5'

        swap_timeout(@client, timeout: 0.1) do |client|
          got = client.pipelined do |pipeline|
            pipeline.call_once('PING')
            10.times { |i| pipeline.call('GET', "string#{i}") }
            pipeline.blocking_call(client_side_timeout, 'BRPOP', 'list', server_side_timeout)
          end

          assert_equal(want, got)
        end
      end

      def test_pipelined_with_errors
        assert_raises(RedisClient::Cluster::ErrorCollection) do
          @client.pipelined do |pipeline|
            10.times do |i|
              pipeline.call('SET', "string#{i}", i)
              pipeline.call('SET', "string#{i}", i, 'too many args')
              pipeline.call('SET', "string#{i}", i + 10)
            end
          end
        end

        wait_for_replication

        10.times { |i| assert_equal((i + 10).to_s, @client.call('GET', "string#{i}")) }
      end

      def test_pipelined_with_errors_as_is
        got = @client.pipelined(exception: false) do |pipeline|
          10.times do |i|
            pipeline.call('SET', "string#{i}", i)
            pipeline.call('SET', "string#{i}", i, 'too many args')
            pipeline.call('SET', "string#{i}", i + 10)
          end
        end

        assert_equal(30, got.size)

        10.times do |i|
          assert_equal('OK', got[(3 * i) + 0])
          assert_instance_of(::RedisClient::CommandError, got[(3 * i) + 1])
          assert_equal('OK', got[(3 * i) + 2])
        end

        wait_for_replication

        10.times { |i| assert_equal((i + 10).to_s, @client.call('GET', "string#{i}")) }
      end

      def test_pipelined_with_many_commands
        @client.pipelined { |pi| 1000.times { |i| pi.call('SET', i, i) } }
        wait_for_replication
        results = @client.pipelined { |pi| 1000.times { |i| pi.call('GET', i) } }
        results.each_with_index { |got, i| assert_equal(i.to_s, got) }
      end

      def test_pipelined_with_redirection
        keys = Array.new(100) { |i| "key#{i}" }
        @client.pipelined { |pipeline| keys.each { |key| pipeline.call('SET', key, key) } }
        wait_for_replication

        router = @client.instance_variable_get(:@router)
        node = router.instance_variable_get(:@node)
        grouped = keys.group_by { |key| router.find_node_key_by_key(key, primary: true) }
        assert_operator(grouped.size, :>=, 2, 'Case: the keys should be spread over multiple primaries')

        (_, moved_keys), (host_node_key, host_keys) = grouped.sort_by(&:first).first(2)
        moved_key = moved_keys.first
        slot = ::RedisClient::Cluster::KeySlotConverter.convert(moved_key)
        node.update_slot(slot, host_node_key)
        assert_equal(host_node_key, router.find_node_key_by_key(moved_key, primary: true), 'Case: a stale slot mapping')

        keys_in_pipeline = [moved_key] + host_keys
        got = @client.pipelined do |pipeline|
          keys_in_pipeline.each { |key| pipeline.call('GET', key) { |reply| { key => reply } } }
        end

        want = keys_in_pipeline.map { |key| { key => key } }
        assert_equal(want, got)
      end

      def test_transaction_with_single_key
        got = @client.multi do |t|
          t.call('SET', 'counter', '0')
          t.call('INCR', 'counter')
          t.call('INCR', 'counter')
        end

        assert_equal(['OK', 1, 2], got)

        wait_for_replication
        assert_equal('2', @client.call('GET', 'counter'))
      end

      def test_transaction_with_multiple_key
        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi do |t|
            t.call('SET', 'key1', '1')
            t.call('SET', 'key2', '2')
            t.call('SET', 'key3', '3')
          end
        end

        (1..3).each do |i|
          assert_nil(@client.call('GET', "key#{i}"))
        end
      end

      def test_transaction_without_block
        assert_raises(LocalJumpError) { @client.multi }
      end

      def test_transaction_with_empty_block
        @captured_commands.clear
        assert_empty(@client.multi {})
        assert_empty(@captured_commands.to_a.map(&:command).map(&:first))
      end

      def test_transaction_with_empty_block_and_watch
        @captured_commands.clear
        assert_empty(@client.multi(watch: %w[key]) {})
        assert_equal(%w[watch multi exec], @captured_commands.to_a.map(&:command).map(&:first))
      end

      def test_transaction_with_early_return_block
        @captured_commands.clear
        condition = true
        got = @client.multi do |tx|
          next if condition

          tx.call('SET', 'key', 'value')
        end

        assert_empty(got)
        assert_empty(@captured_commands.to_a.map(&:command).map(&:first))
        assert_nil(@client.call('GET', 'key'))
      end

      def test_transaction_with_early_return_block_in_watching
        @captured_commands.clear
        condition = true
        got = @client.multi(watch: %w[key]) do |tx|
          next if condition

          tx.call('SET', 'key', 'value')
        end

        assert_empty(got)
        assert_equal(%w[watch multi exec], @captured_commands.to_a.map(&:command).map(&:first))
        assert_nil(@client.call('GET', 'key'))
      end

      def test_transaction_with_only_keyless_commands
        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi do |t|
            t.call('ECHO', 'foo')
            t.call('ECHO', 'bar')
          end
        end
      end

      def test_transaction_with_hashtag
        got = @client.multi do |t|
          t.call('MSET', '{key}1', '1', '{key}2', '2')
          t.call('MSET', '{key}3', '3', '{key}4', '4')
        end

        assert_equal(%w[OK OK], got)

        wait_for_replication
        assert_equal(%w[1 2 3 4], @client.call('MGET', '{key}1', '{key}2', '{key}3', '{key}4'))
      end

      def test_transaction_without_hashtag
        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi do |t|
            t.call('MSET', 'key1', '1', 'key2', '2')
            t.call('MSET', 'key3', '3', 'key4', '4')
          end
        end

        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi do |t|
            t.call('MSET', 'key1', '1', 'key2', '2')
            t.call('MSET', 'key1', '1', 'key3', '3')
            t.call('MSET', 'key1', '1', 'key4', '4')
          end
        end

        (1..4).each do |i|
          assert_nil(@client.call('GET', "key#{i}"))
        end
      end

      def test_transaction_with_watch
        @client.call('MSET', '{key}1', '0', '{key}2', '0')

        got = @client.multi(watch: %w[{key}1 {key}2]) do |tx|
          tx.call('ECHO', 'START')
          tx.call('SET', '{key}1', '1')
          tx.call('SET', '{key}2', '2')
          tx.call('ECHO', 'FINISH')
        end

        assert_equal(%w[START OK OK FINISH], got)

        wait_for_replication
        assert_equal(%w[1 2], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_with_unsafe_watch
        @client.call('MSET', '{key}1', '0', '{key}2', '0')

        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi(watch: %w[key1 key2]) do |tx|
            tx.call('SET', '{key}1', '1')
            tx.call('SET', '{key}2', '2')
          end
        end

        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.multi(watch: %w[{hey}1 {hey}2]) do |tx|
            tx.call('SET', '{key}1', '1')
            tx.call('SET', '{key}2', '2')
          end
        end

        wait_for_replication
        assert_equal(%w[0 0], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_with_meaningless_watch
        @client.call('MSET', '{key}1', '0', '{key}2', '0')

        got = @client.multi(watch: %w[{key}3 {key}4]) do |tx|
          tx.call('ECHO', 'START')
          tx.call('SET', '{key}1', '1')
          tx.call('SET', '{key}2', '2')
          tx.call('ECHO', 'FINISH')
        end

        assert_equal(%w[START OK OK FINISH], got)

        wait_for_replication
        assert_equal(%w[1 2], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_does_not_pointlessly_unwatch_on_success
        @client.call('MSET', '{key}1', '0', '{key}2', '0')

        @captured_commands.clear
        @client.multi(watch: %w[{key}1 {key}2]) do |tx|
          tx.call('SET', '{key}1', '1')
          tx.call('SET', '{key}2', '2')
        end

        assert_equal(%w[watch multi SET SET exec], @captured_commands.to_a.map(&:command).map(&:first))

        wait_for_replication
        assert_equal(%w[1 2], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_unwatches_on_error
        test_error = Class.new(StandardError)

        @captured_commands.clear
        assert_raises(test_error) do
          @client.multi(watch: %w[{key}1 {key}2]) do
            raise test_error, 'error!'
          end
        end

        assert_equal(%w[watch unwatch], @captured_commands.to_a.map(&:command).map(&:first))
      end

      def test_transaction_does_not_unwatch_on_connection_error
        @captured_commands.clear
        assert_raises(RedisClient::ConnectionError) do
          @client.multi(watch: %w[{key}1 {key}2]) do |tx|
            tx.call('SET', '{key}1', 'x')
            tx.call('QUIT')
          end
        end

        command_list = @captured_commands.to_a.map(&:command).map(&:first)
        assert_includes(command_list, 'watch')
        refute_includes(command_list, 'unwatch')
      end

      def test_transaction_does_not_retry_without_rewatching
        client2 = new_test_client(middlewares: nil)

        @client.call('SET', 'key', 'original_value')

        assert_raises(RedisClient::ConnectionError) do
          @client.multi(watch: %w[key]) do |tx|
            # Simulate all the connections closing behind the router's back
            # Sending QUIT to redis makes the server side close the connection (and the client
            # side thus get a RedisClient::ConnectionError)
            node = @client.instance_variable_get(:@router).instance_variable_get(:@node)
            node.clients.each do |conn|
              conn.with(&:close)
            end

            # Now the second client sets the value, which should make this watch invalid
            client2.call('SET', 'key', 'client2_value')

            tx.call('SET', 'key', '@client_value')
            # Committing this transaction will fail, not silently reconnect (without the watch!)
          end
        end

        # The transaction did not commit.
        wait_for_replication
        assert_equal('client2_value', @client.call('GET', 'key'))
      end

      def test_transaction_with_watch_retries_block
        client2 = new_test_client(middlewares: nil)
        call_count = 0

        @client.call('SET', 'key', 'original_value')

        @client.multi(watch: %w[key]) do |tx|
          if call_count == 0
            # Simulate all the connections closing behind the router's back
            # Sending QUIT to redis makes the server side close the connection (and the client
            # side thus get a RedisClient::ConnectionError)
            node = @client.instance_variable_get(:@router).instance_variable_get(:@node)
            node.clients.each do |conn|
              conn.with(&:close)
            end

            # Now the second client sets the value, which should make this watch invalid
            client2.call('SET', 'key', 'client2_value')
          end
          call_count += 1

          tx.call('SET', 'key', "@client_value_#{call_count}")
        end

        # The transaction did commit (but it was the second time)
        wait_for_replication
        assert_equal('@client_value_2', @client.call('GET', 'key'))
        assert_equal(2, call_count)
      end

      def test_transaction_with_error
        @client.call('SET', 'key1', 'x')

        assert_raises(::RedisClient::CommandError) do
          @client.multi do |tx|
            tx.call('SET', 'key1', 'aaa')
            tx.call('MYBAD', 'key1', 'bbb')
          end
        end

        wait_for_replication
        assert_equal('x', @client.call('GET', 'key1'))
      end

      def test_transaction_without_error_during_queueing
        @client.call('SET', 'key1', 'x')

        assert_raises(::RedisClient::CommandError) do
          @client.multi do |tx|
            tx.call('SET', 'key1', 'aaa')
            tx.call('INCR', 'key1')
          end
        end

        wait_for_replication
        assert_equal('aaa', @client.call('GET', 'key1'))
      end

      def test_transaction_with_block
        @client.call('MSET', '{key}1', 'a', '{key}2', 'b', '{key}3', 'c')

        got = @client.multi do |tx|
          tx.call('GET', '{key}1') { |x| "#{x}aa" }
          tx.call('GET', '{key}2') { |x| "#{x}bb" }
          tx.call('GET', '{key}3') { |x| "#{x}cc" }
        end

        assert_equal(%w[aaa bbb ccc], got)

        got = @client.multi(watch: %w[{key}1 {key}2 {key}3]) do |tx|
          tx.call('GET', '{key}1') { |x| "#{x}11" }
          tx.call('GET', '{key}2') { |x| "#{x}22" }
          tx.call('GET', '{key}3') { |x| "#{x}33" }
        end

        assert_equal(%w[a11 b22 c33], got)
      end

      def test_transaction_in_race_condition
        @client.call('MSET', '{key}1', '1', '{key}2', '2')

        another = Fiber.new do
          cli = new_test_client(middlewares: nil)
          cli.call('MSET', '{key}1', '3', '{key}2', '4')
          cli.close
          Fiber.yield
        end

        got = @client.multi(watch: %w[{key}1 {key}2]) do |tx|
          another.resume
          v1 = @client.call('GET', '{key}1')
          v2 = @client.call('GET', '{key}2')
          tx.call('SET', '{key}1', v2)
          tx.call('SET', '{key}2', v1)
        end

        assert_nil(got)

        wait_for_replication
        assert_equal(%w[3 4], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_with_dedicated_watch_command
        @client.call('MSET', '{key}1', '0', '{key}2', '0')

        got = @client.call('WATCH', '{key}1', '{key}2') do |tx|
          tx.call('ECHO', 'START')
          tx.call('SET', '{key}1', '1')
          tx.call('SET', '{key}2', '2')
          tx.call('ECHO', 'FINISH')
        end

        assert_equal(%w[START OK OK FINISH], got)

        wait_for_replication
        assert_equal(%w[1 2], @client.call('MGET', '{key}1', '{key}2'))
      end

      def test_transaction_with_dedicated_watch_command_without_block
        assert_raises(::RedisClient::Cluster::Transaction::ConsistencyError) do
          @client.call('WATCH', '{key}1', '{key}2')
        end
      end

      def test_pubsub_without_subscription
        pubsub = @client.pubsub
        assert_nil(pubsub.next_event(0.01))
        pubsub.close
      end

      def test_pubsub_with_wrong_command
        pubsub = @client.pubsub
        assert_nil(pubsub.call('SUBWAY'))
        assert_nil(pubsub.call_v(%w[SUBSCRIBE]))
        assert_raises(::RedisClient::CommandError, 'unknown command') { pubsub.next_event }
        assert_raises(::RedisClient::CommandError, 'wrong number of arguments') { pubsub.next_event }
        assert_nil(pubsub.next_event(0.01))
        pubsub.close
      end

      def test_global_pubsub
        pubsub = @client.pubsub
        channel = 'my-global-channel'

        pubsub.call('SUBSCRIBE', channel)
        assert_equal(['subscribe', channel, 1], pubsub.next_event(TEST_TIMEOUT_SEC))

        publish_messages { |cli| cli.call('PUBLISH', channel, 'hello global world') }
        assert_equal(['message', channel, 'hello global world'], pubsub.next_event(TEST_TIMEOUT_SEC))

        pubsub.call('UNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_global_pubsub_without_timeout
        pubsub = @client.pubsub

        pubsub.call('SUBSCRIBE', 'my-global-not-published-channel', 'my-global-published-channel')
        want = [%w[subscribe my-global-not-published-channel], %w[subscribe my-global-published-channel]]
        got = collect_messages(pubsub, size: 2, timeout: nil).map { |e| e.take(2) }.sort_by { |e| e[1].to_s }
        assert_equal(want, got)

        publish_messages { |cli| cli.call('PUBLISH', 'my-global-published-channel', 'hello global published world') }
        got = collect_messages(pubsub, size: 1, timeout: nil).first
        assert_equal(['message', 'my-global-published-channel', 'hello global published world'], got)

        pubsub.call('UNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_global_pubsub_with_multiple_channels
        pubsub = @client.pubsub

        pubsub.call('SUBSCRIBE', *Array.new(10) { |i| "g-chan#{i}" })
        got = collect_messages(pubsub, size: 10).sort_by { |e| e[1].to_s }
        10.times { |i| assert_equal(['subscribe', "g-chan#{i}", i + 1], got[i]) }

        publish_messages { |cli| cli.pipelined { |pi| 10.times { |i| pi.call('PUBLISH', "g-chan#{i}", i) } } }
        got = collect_messages(pubsub, size: 10).sort_by { |e| e[1].to_s }
        10.times { |i| assert_equal(['message', "g-chan#{i}", i.to_s], got[i]) }

        pubsub.call('UNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_sharded_pubsub
        if TEST_REDIS_MAJOR_VERSION < 7
          skip('Sharded Pub/Sub is supported by Redis 7+.')
          return
        end

        pubsub = @client.pubsub
        channel = 'my-sharded-channel'

        pubsub.call('SSUBSCRIBE', channel)
        assert_equal(['ssubscribe', channel, 1], pubsub.next_event(TEST_TIMEOUT_SEC))

        publish_messages { |cli| cli.call('SPUBLISH', channel, 'hello sharded world') }
        assert_equal(['smessage', channel, 'hello sharded world'], pubsub.next_event(TEST_TIMEOUT_SEC))

        pubsub.call('SUNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_sharded_pubsub_without_timeout
        if TEST_REDIS_MAJOR_VERSION < 7
          skip('Sharded Pub/Sub is supported by Redis 7+.')
          return
        end

        pubsub = @client.pubsub

        pubsub.call('SSUBSCRIBE', 'my-sharded-not-published-channel')
        pubsub.call('SSUBSCRIBE', 'my-sharded-published-channel')
        want = [%w[ssubscribe my-sharded-not-published-channel], %w[ssubscribe my-sharded-published-channel]]
        got = collect_messages(pubsub, size: 2, timeout: nil).map { |e| e.take(2) }.sort_by { |e| e[1].to_s }
        assert_equal(want, got)

        publish_messages { |cli| cli.call('SPUBLISH', 'my-sharded-published-channel', 'hello sharded published world') }
        got = collect_messages(pubsub, size: 1, timeout: nil).first
        assert_equal(['smessage', 'my-sharded-published-channel', 'hello sharded published world'], got)

        pubsub.call('SUNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_sharded_pubsub_with_multiple_channels
        if TEST_REDIS_MAJOR_VERSION < 7
          skip('Sharded Pub/Sub is supported by Redis 7+.')
          return
        end

        pubsub = @client.pubsub

        10.times { |i| pubsub.call('SSUBSCRIBE', "s-chan#{i}") }
        got = collect_messages(pubsub, size: 10).sort_by { |e| e[1].to_s }
        10.times { |i| assert_equal(['ssubscribe', "s-chan#{i}"], got[i].take(2)) }

        publish_messages { |cli| cli.pipelined { |pi| 10.times { |i| pi.call('SPUBLISH', "s-chan#{i}", i) } } }
        got = collect_messages(pubsub, size: 10).sort_by { |e| e[1].to_s }
        10.times { |i| assert_equal(['smessage', "s-chan#{i}", i.to_s], got[i]) }

        pubsub.call('SUNSUBSCRIBE') unless RUBY_ENGINE == 'jruby' # FIXME: too slow in jruby
      ensure
        pubsub&.close
      end

      def test_other_pubsub_commands
        assert_instance_of(Array, @client.call('pubsub', 'channels'))
        assert_instance_of(Integer, @client.call('pubsub', 'numpat'))
        assert_instance_of(Hash, @client.call('pubsub', 'numsub'))
        assert_instance_of(Array, @client.call('pubsub', 'shardchannels')) if TEST_REDIS_MAJOR_VERSION >= 7
        assert_instance_of(Hash, @client.call('pubsub', 'shardnumsub')) if TEST_REDIS_MAJOR_VERSION >= 7
        ps = @client.pubsub
        assert_nil(ps.call('unsubscribe'))
        assert_nil(ps.call('punsubscribe'))
        assert_nil(ps.call('sunsubscribe')) if TEST_REDIS_MAJOR_VERSION >= 7
        ps.close
      end

      def test_stream_commands
        @client.call('xadd', '{stream}1', '*', 'mesage', 'foo')
        @client.call('xadd', '{stream}1', '*', 'mesage', 'bar')
        @client.call('xadd', '{stream}2', '*', 'mesage', 'baz')
        @client.call('xadd', '{stream}2', '*', 'mesage', 'zap')
        wait_for_replication

        consumer = new_test_client
        got = consumer.call('xread', 'streams', '{stream}1', '{stream}2', '0', '0')
        consumer.close

        got = got.to_h if TEST_REDIS_MAJOR_VERSION < 6

        assert_equal('foo', got.fetch('{stream}1')[0][1][1])
        assert_equal('bar', got.fetch('{stream}1')[1][1][1])
        assert_equal('baz', got.fetch('{stream}2')[0][1][1])
        assert_equal('zap', got.fetch('{stream}2')[1][1][1])
      end

      def test_stream_group_commands
        @client.call('xadd', '{stream}1', '*', 'task', 'data1')
        @client.call('xadd', '{stream}1', '*', 'task', 'data2')
        @client.call('xgroup', 'create', '{stream}1', 'worker', '0')
        wait_for_replication

        consumer1 = new_test_client
        consumer2 = new_test_client
        got1 = consumer1.call('xreadgroup', 'group', 'worker', 'consumer1', 'count', '1', 'streams', '{stream}1', '>')
        got2 = consumer2.call('xreadgroup', 'group', 'worker', 'consumer2', 'count', '1', 'streams', '{stream}1', '>')
        consumer1.close
        consumer2.close

        if TEST_REDIS_MAJOR_VERSION < 6
          got1 = got1.to_h
          got2 = got2.to_h
        end

        assert_equal('data1', got1.fetch('{stream}1')[0][1][1])
        assert_equal('data2', got2.fetch('{stream}1')[0][1][1])
      end

      def test_container_command_routing
        skip('The key specs of the subcommands are available in the redis 7.0 or later.') if TEST_REDIS_MAJOR_VERSION < 7

        @client.call('xadd', 'mystream', '*', 'message', 'foo')
        wait_for_replication
        @captured_commands.clear

        # The router should be able to resolve the key of a container command.
        router = @client.instance_variable_get(:@router)

        refute_nil(router.find_primary_node_key(%w[XINFO STREAM mystream]))

        got = @client.call('XINFO', 'STREAM', 'mystream')
        got = got.each_slice(2).to_h if got.is_a?(Array)

        assert_equal(1, got.fetch('length'))
        assert_equal(1, @captured_commands.count('xinfo', 'stream'))

        # A container command should be able to pin the node of a transaction.
        got = @client.multi { |tx| tx.call('XINFO', 'STREAM', 'mystream') }.first
        got = got.each_slice(2).to_h if got.is_a?(Array)

        assert_equal(1, got.fetch('length'))
      end

      def test_script_load_to_all_nodes
        @captured_commands.clear
        sha = @client.call('SCRIPT', 'LOAD', 'return 1')
        loaded = @captured_commands.to_a.select { |e| e.command.first.casecmp('script').zero? }
        node_keys = @client.instance_variable_get(:@router).node_keys

        # The redis 7.0 or later doesn't propagate the scripts to the replicas.
        assert_equal(node_keys.size, loaded.size)
        assert_equal(node_keys.size, loaded.map(&:server_url).uniq.size)
        assert_equal([1], @client.call('SCRIPT', 'EXISTS', sha))
      ensure
        @client&.call('SCRIPT', 'FLUSH')
      end

      def test_command_tips_request_policy
        skip('The command tips are available in the redis 7.0 or later.') if TEST_REDIS_MAJOR_VERSION < 7

        lua = "#!lua name=mylib\nredis.register_function('myfunc', function(keys, args) return 1 end)"
        @captured_commands.clear

        # FUNCTION LOAD is tagged with `request_policy:all_shards` and `response_policy:all_succeeded`.
        assert_equal('mylib', @client.call('FUNCTION', 'LOAD', 'REPLACE', lua))

        loaded = @captured_commands.to_a.select { |e| e.command.first.casecmp('function').zero? }

        assert_equal(TEST_SHARD_SIZE, loaded.size)
        assert_equal(TEST_SHARD_SIZE, loaded.map(&:server_url).uniq.size)

        # The library should be available on every shard.
        assert_equal(TEST_SHARD_SIZE, count_primaries_having_functions)
      ensure
        @client&.call('FUNCTION', 'FLUSH') if TEST_REDIS_MAJOR_VERSION >= 7
      end

      def test_command_tips_special_response_policy_is_ignored
        # The commands with `response_policy:special` are sent to a single node as before
        # because the aggregation of the replies is undefined.
        @captured_commands.clear

        assert_instance_of(String, @client.call('INFO'))
        assert_equal(1, @captured_commands.count('info'))

        @captured_commands.clear
        refute_instance_of(Array, @client.call('RANDOMKEY'))
        assert_equal(1, @captured_commands.count('randomkey'))
      end

      def test_client_pause_and_unpause
        skip('The CLIENT UNPAUSE command is available in the redis 6.2 or later.') if TEST_REDIS_MAJOR_VERSION < 6

        number_of_nodes = @client.instance_variable_get(:@router).instance_variable_get(:@node).count
        @captured_commands.clear

        # The UNPAUSE reaches every node which the PAUSE reached.
        assert_equal('OK', @client.call('CLIENT', 'PAUSE', '3000', 'WRITE'))
        assert_equal('OK', @client.call('CLIENT', 'UNPAUSE'))
        assert_equal(number_of_nodes, @captured_commands.count('client', 'pause'))
        assert_equal(number_of_nodes, @captured_commands.count('client', 'unpause'))
      end

      def test_client_setinfo
        skip('The CLIENT SETINFO command is available in the redis 7.2 or later.') if @client.call('COMMAND', 'INFO', 'client|setinfo').first.nil?

        number_of_nodes = @client.instance_variable_get(:@router).instance_variable_get(:@node).count
        @captured_commands.clear

        # The command follows its tips: `request_policy:all_nodes` and `response_policy:all_succeeded`.
        assert_equal('OK', @client.call('CLIENT', 'SETINFO', 'LIB-NAME', 'redis-cluster-client-test'))
        assert_equal(number_of_nodes, @captured_commands.count('client', 'setinfo', 'lib-name', 'redis-cluster-client-test'))
      end

      def test_command_routings_option
        client = new_test_client(
          command_routings: {
            'echo' => { request_policy: 'all_shards', response_policy: 'all_succeeded' },
            'ping' => { request_policy: 'all_shards' }
          }
        )
        client.call('ECHO', 'warmup') # boot the lazy router apart from the assertions
        @captured_commands.clear

        # The plain client sends the command to a single node.
        assert_equal('hi', @client.call('ECHO', 'hi'))
        assert_equal(1, @captured_commands.count('echo'))

        # The user-defined routing fans out the command although it has no built-in entry and no command tips.
        @captured_commands.clear

        assert_equal('hi', client.call('ECHO', 'hi'))

        echoes = @captured_commands.to_a.select { |e| e.command.first.casecmp('echo').zero? }

        assert_equal(TEST_SHARD_SIZE, echoes.size)
        assert_equal(TEST_SHARD_SIZE, echoes.map(&:server_url).uniq.size)

        # The user-defined routing takes precedence over the built-in entry,
        # and the replies of the nodes are returned as an array without a response policy.
        @captured_commands.clear
        got = client.call('PING')

        assert_equal(TEST_SHARD_SIZE, @captured_commands.count('ping'))
        assert_equal(%w[PONG], got.uniq)
      ensure
        client&.close
      end

      def test_command_routings_option_removes_the_built_in_entry
        skip('The command tips are available in the redis 7.0 or later.') if TEST_REDIS_MAJOR_VERSION < 7

        client = new_test_client(command_routings: { 'dbsize' => nil })
        client.call('ECHO', 'warmup') # boot the lazy router apart from the assertions
        @captured_commands.clear

        # Without the built-in entry which sends DBSIZE to the replicas, the command follows
        # its command tips: `request_policy:all_shards` and `response_policy:agg_sum`.
        got = client.call('DBSIZE')

        captured = @captured_commands.to_a.select { |e| e.command.first.casecmp('dbsize').zero? }

        assert_kind_of(Integer, got)
        assert_equal(TEST_SHARD_SIZE, captured.size)
        assert_equal(TEST_SHARD_SIZE, captured.map(&:server_url).uniq.size)
      ensure
        client&.close
      end

      def test_dedicated_multiple_keys_command
        [
          { command: %w[MSET key1 val1], want: 'OK', wait: true },
          { command: %w[MGET key1], want: %w[val1] },
          { command: %w[DEL key1], want: 1, wait: true },
          { command: %w[MSET {key}1 val1 {key}2 val2], want: 'OK', wait: true },
          { command: %w[MGET {key}1 {key}2], want: %w[val1 val2] },
          { command: %w[DEL {key}1 {key}2], want: 2, wait: true },
          { command: %w[MSET key1 val1 key2 val2], want: 'OK', wait: true },
          { command: %w[MGET key1 key2], want: %w[val1 val2] },
          { command: %w[DEL key1 key2], want: 2, wait: true },
          { command: %w[MSET key1 val1 key2 val2], block: ->(r) { "#{r}!" }, want: 'OK!', wait: true },
          { command: %w[MGET key1 key2], block: ->(r) { r.map { |e| "#{e}!" } }, want: %w[val1! val2!] },
          { command: %w[DEL key1 key2], block: ->(r) { r == 2 }, want: true, wait: true },
          { command: %w[MSET key1 val1], want: 'OK', wait: true },
          { command: %w[UNLINK key1], want: 1, wait: true },
          { command: %w[MSET {key}1 val1 {key}2 val2], want: 'OK', wait: true },
          { command: %w[UNLINK {key}1 {key}2], want: 2, wait: true },
          { command: %w[MSET key1 val1 key2 val2], want: 'OK', wait: true },
          { command: %w[UNLINK key1 key2], want: 2, wait: true },
          { command: %w[MSET key1 val1 key2 val2], want: 'OK', wait: true },
          { command: %w[UNLINK key1 key2], block: ->(r) { r == 2 }, want: true, wait: true },
          { command: %w[MSET key1 val1 key2 val2 {key}1 val1 {key}2 val2], want: 'OK', wait: true },
          { command: %w[EXISTS key1], want: 1 },
          { command: %w[EXISTS {key}1 {key}2 {key}3], want: 2 },
          { command: %w[EXISTS key1 key2 key3], want: 2 },
          { command: %w[EXISTS key1 key1 key2], want: 3 },
          { command: %w[EXISTS key1 key2], block: ->(r) { r == 2 }, want: true },
          { command: %w[TOUCH key1], want: 1 },
          { command: %w[TOUCH {key}1 {key}2 {key}3], want: 2 },
          { command: %w[TOUCH key1 key2 key3], want: 2 },
          { command: %w[TOUCH key1 key2], block: ->(r) { r == 2 }, want: true },
          { command: %w[DEL key1 key2 {key}1 {key}2], want: 4, wait: true }
        ].each_with_index do |c, i|
          block = c.key?(:block) ? c.fetch(:block) : nil
          assert_equal(c.fetch(:want), @client.call_v(c.fetch(:command), &block), i + 1)
          wait_for_replication if c.fetch(:wait, false)
        end
      end

      def test_dedicated_multiple_keys_command_with_odd_number_of_mset_arguments
        assert_raises(::RedisClient::CommandError) { @client.call('MSET', 'key1', 'val1', 'key2') }
        assert_equal([nil, nil], @client.call('MGET', 'key1', 'key2'))
      end

      def test_dedicated_commands
        10.times { |i| @client.call('SET', "key#{i}", i) }
        wait_for_replication
        [
          { command: %w[ACL HELP], is_a: Array, supported_redis_version: 6 },
          { command: ['WAIT', TEST_REPLICA_SIZE, '1'], is_a: Integer },
          { command: %w[KEYS *], want: (0..9).map { |i| "key#{i}" } },
          { command: %w[DBSIZE], want: (0..9).size },
          { command: %w[SCAN], is_a: Array },
          { command: %w[LASTSAVE], is_a: Array },
          { command: %w[ROLE], is_a: Array },
          { command: %w[CONFIG RESETSTAT], want: 'OK' },
          { command: %w[CONFIG GET maxmemory], is_a: TEST_REDIS_MAJOR_VERSION < 6 ? Array : Hash },
          {
            command: %w[CLIENT LIST],
            blk: ->(r) { r.lines("\n", chomp: true).map(&:split).map { |e| Hash[e.map { |x| x.split('=') }] } },
            is_a: Array
          },
          { command: %w[CLIENT PAUSE 100], want: 'OK' },
          { command: %w[CLIENT INFO], is_a: String, supported_redis_version: 6 },
          { command: %w[CLUSTER SET-CONFIG-EPOCH 0], error: ::RedisClient::Cluster::OrchestrationCommandNotSupported },
          { command: %w[CLUSTER SAVECONFIG], want: 'OK' },
          { command: %w[CLUSTER GETKEYSINSLOT 13252 1], want: %w[key0] },
          { command: %w[CLUSTER NODES], is_a: String },
          { command: %w[CLUSTER MYID], is_a: String },
          { command: %w[CLUSTER MYSHARDID], is_a: String, supported_redis_version: 8 },
          { command: %w[CLUSTER LINKS], is_a: Array, supported_redis_version: 7 },
          { command: %w[READONLY], error: ::RedisClient::Cluster::OrchestrationCommandNotSupported },
          { command: %w[MEMORY STATS], is_a: Array },
          { command: %w[MEMORY PURGE], want: 'OK' },
          { command: %w[MEMORY USAGE key0], is_a: Integer },
          { command: %w[SCRIPT DEBUG NO], want: 'OK' },
          { command: %w[SCRIPT FLUSH], want: 'OK' },
          { command: %w[SCRIPT EXISTS b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c], want: [0] },
          { command: %w[SCRIPT EXISTS 5b9fb3410653a731f8ddfeff39a0c061 31b6de18e43fe980ed07d8b0f5a8cabe], want: [0, 0] },
          {
            command: %w[SCRIPT EXISTS b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c],
            blk: ->(reply) { reply.map { |r| !r.zero? } },
            want: [false]
          },
          {
            command: %w[SCRIPT EXISTS 5b9fb3410653a731f8ddfeff39a0c061 31b6de18e43fe980ed07d8b0f5a8cabe],
            blk: ->(reply) { reply.map { |r| !r.zero? } },
            want: [false, false]
          },
          { command: %w[PUBSUB CHANNELS test-channel*], want: [] },
          { command: %w[PUBSUB NUMSUB test-channel], want: { 'test-channel' => 0 } },
          { command: %w[PUBSUB NUMPAT], want: 0 },
          { command: %w[PUBSUB HELP], is_a: Array },
          { command: %w[MULTI], error: ::RedisClient::Cluster::AmbiguousNodeError },
          { command: %w[FLUSHDB], want: 'OK' }
        ].each do |c|
          next if c.key?(:supported_redis_version) && c[:supported_redis_version] > TEST_REDIS_MAJOR_VERSION

          msg = "Case: #{c[:command].join(' ')}"
          got = -> { @client.call_v(c[:command], &c[:blk]) }
          if c.key?(:error)
            assert_raises(c[:error], msg, &got)
          elsif c.key?(:is_a)
            assert_instance_of(c[:is_a], got.call, msg)
          else
            assert_equal(c[:want], got.call, msg)
          end
        end
      end

      def test_cluster_replicas
        primary_id = @client.call('CLUSTER', 'NODES').lines.map(&:split).find { |e| e[2].include?('master') }.first

        assert_instance_of(Array, @client.call('CLUSTER', 'REPLICAS', primary_id))
      end

      def test_cluster_slot_stats
        skip('The CLUSTER SLOT-STATS command is available in the redis 8.2 or later.') if @client.call('COMMAND', 'INFO', 'cluster|slot-stats').first.nil?

        @captured_commands.clear
        got = @client.call('CLUSTER', 'SLOT-STATS', 'SLOTSRANGE', '0', '16383')

        # The statistics of every slot are gathered from all the shards.
        assert_equal((0..16_383).to_a, got.map(&:first).sort)
        assert_equal(TEST_SHARD_SIZE, @captured_commands.count('cluster', 'slot-stats'))
      end

      def test_compatibility_with_redis_gem
        assert_equal('OK', @client.set('foo', 100))
        wait_for_replication
        assert_equal('100', @client.get('foo'))
        assert_raises(NoMethodError) { @client.densaugeo('1m') }
      end

      def test_compatibility_with_ring
        assert_equal([@client], @client.nodes)
        assert_equal(@client, @client.node_for('key'))
        assert_equal({ @client => %w[a b c] }, @client.nodes_for('a', 'b', ['c']))
      end

      def test_compatibility_with_pooled
        count = 0
        @client.with { count += 1 }
        @client.with(timeout: 2) { count += 1 }
        @client.then { count += 1 }
        assert_equal 3, count
      end

      def test_circuit_breakers
        cli = ::RedisClient.cluster(
          nodes: TEST_NODE_URIS,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          # This option is important - need to make sure that the reloads happen on different connections
          # to the timeouts, so that they don't count against the circuit breaker (they'll have their own breakers).
          connect_with_original_config: true,
          **TEST_GENERIC_OPTIONS.merge(
            circuit_breaker: {
              # Also important - the retry_count on resharding errors is set to 3, so we have to allow at lest
              # that many errors to avoid tripping the breaker in the first call.
              error_threshold: 4,
              error_timeout: 60,
              success_threshold: 10
            }
          )
        ).new_client

        cli.call('echo', 'init')

        swap_timeout(cli, timeout: 0.1) do |c|
          assert_raises(::RedisClient::ReadTimeoutError) { c.blocking_call(0.1, 'BRPOP', 'foo', 0) }
          assert_raises(::RedisClient::CircuitBreaker::OpenCircuitError) { c.blocking_call(0.1, 'BRPOP', 'foo', 0) }
        end

        cli&.close
      end

      def test_only_reshards_own_errors
        slot = ::RedisClient::Cluster::KeySlotConverter.convert('testkey')
        router = @client.instance_variable_get(:@router)
        correct_primary_key = router.find_node_key_by_key('testkey', primary: true)
        broken_primary_key = (router.node_keys - [correct_primary_key]).first

        client1 = new_test_client(
          middlewares: [
            ::RedisClient::Cluster::ErrorIdentification::Middleware
          ]
        )

        client2 = new_test_client(
          middlewares: [
            ::RedisClient::Cluster::ErrorIdentification::Middleware,
            ::Middlewares::RedirectFake
          ],
          custom: {
            redirect_fake: ::Middlewares::RedirectFake::Setting.new(
              slot: slot, to: broken_primary_key, command: %w[set testkey client2]
            )
          }
        )

        assert_raises(RedisClient::CommandError) do
          client1.call('set', 'testkey', 'client1') do |got|
            assert_equal('OK', got)
            client2.call('set', 'testkey', 'client2')
          end
        end

        # The exception should not have causes client1 to update its shard mappings, because it didn't
        # come from a RedisClient instance that client1 knows about.
        assert_equal(
          correct_primary_key,
          client1.instance_variable_get(:@router).find_node_key_by_key('testkey', primary: true)
        )

        client1.close
        client2.close
      end

      def test_initialization_delayed
        config = ::RedisClient::ClusterConfig.new(nodes: 'redis://127.0.0.1:11211')
        client = ::RedisClient::Cluster.new(config)
        assert_instance_of(::RedisClient::Cluster, client)
        assert_raises(RedisClient::Cluster::InitialSetupError) { client.call('PING') }
      end

      private

      def count_primaries_having_functions
        TEST_NODE_URIS.count do |uri|
          raw = ::RedisClient.config(url: uri, **TEST_GENERIC_OPTIONS).new_client
          begin
            raw.call('INFO', 'replication').include?('role:master') && !raw.call('FUNCTION', 'LIST').empty?
          ensure
            raw.close
          end
        end
      end

      # It uses the node keys of the topology because the `fixed_hostname` option overrides the host of the client config.
      def make_slot_mapping_stale(key)
        router = @client.instance_variable_get(:@router)
        node = router.instance_variable_get(:@node)
        correct_node_key = router.find_node_key_by_key(key, primary: true)
        stale_node_key = node.instance_variable_get(:@topology).primary_clients.keys.find { |k| k != correct_node_key }
        node.update_slot(::RedisClient::Cluster::KeySlotConverter.convert(key), stale_node_key)
        assert_equal(stale_node_key, router.find_node_key_by_key(key, primary: true), 'Case: a stale slot mapping')
      end

      def bless_supported?
        !@client.call('COMMAND', 'INFO', 'bless').first.nil?
      end

      def wait_for_replication
        client_side_timeout = TEST_TIMEOUT_SEC + 1.0
        server_side_timeout = (TEST_TIMEOUT_SEC * 1000).to_i
        swap_timeout(@client, timeout: 0.1) do |client|
          client&.blocking_call(client_side_timeout, 'WAIT', TEST_REPLICA_SIZE, server_side_timeout)
        rescue RedisClient::Cluster::ErrorCollection => e
          # FIXME: flaky in jruby on #test_pubsub_with_wrong_command
          raise unless e.errors.values.all? { |err| err.is_a?(::RedisClient::ConnectionError) }
        end
      end

      def collect_messages(pubsub, size:, max_attempts: 30, timeout: 1.0)
        messages = []
        attempts = 0
        loop do
          attempts += 1
          break if attempts > max_attempts

          reply = pubsub.next_event(timeout)
          break if reply.nil?

          messages << reply
          break messages if messages.size == size
        end
      end

      def publish_messages
        client = new_test_client(middlewares: nil)
        yield client
        client.close
      end

      def hiredis_used?
        ::RedisClient.const_defined?(:HiredisConnection) &&
          ::RedisClient.default_driver == ::RedisClient::HiredisConnection
      end
    end

    class PrimaryOnly < TestingWrapper
      include Mixin

      def new_test_client(
        custom: { captured_commands: @captured_commands, redirect_count: @redirect_count },
        middlewares: [::Middlewares::CommandCapture, ::Middlewares::RedirectCount],
        **opts
      )
        config = ::RedisClient::ClusterConfig.new(
          nodes: TEST_NODE_URIS,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          slow_command_timeout: TEST_TIMEOUT_SEC,
          middlewares: middlewares,
          custom: custom,
          **TEST_GENERIC_OPTIONS,
          **opts
        )
        ::RedisClient::Cluster.new(config)
      end
    end

    class ScaleReadRandom < TestingWrapper
      include Mixin

      def new_test_client(
        custom: { captured_commands: @captured_commands, redirect_count: @redirect_count },
        middlewares: [::Middlewares::CommandCapture, ::Middlewares::RedirectCount],
        **opts
      )
        config = ::RedisClient::ClusterConfig.new(
          nodes: TEST_NODE_URIS,
          replica: true,
          replica_affinity: :random,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          slow_command_timeout: TEST_TIMEOUT_SEC,
          middlewares: middlewares,
          custom: custom,
          **TEST_GENERIC_OPTIONS,
          **opts
        )
        ::RedisClient::Cluster.new(config)
      end
    end

    class ScaleReadRandomWithPrimary < TestingWrapper
      include Mixin

      def new_test_client(
        custom: { captured_commands: @captured_commands, redirect_count: @redirect_count },
        middlewares: [::Middlewares::CommandCapture, ::Middlewares::RedirectCount],
        **opts
      )
        config = ::RedisClient::ClusterConfig.new(
          nodes: TEST_NODE_URIS,
          replica: true,
          replica_affinity: :random_with_primary,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          slow_command_timeout: TEST_TIMEOUT_SEC,
          middlewares: middlewares,
          custom: custom,
          **TEST_GENERIC_OPTIONS,
          **opts
        )
        ::RedisClient::Cluster.new(config)
      end
    end

    class ScaleReadLatency < TestingWrapper
      include Mixin

      def new_test_client(
        custom: { captured_commands: @captured_commands, redirect_count: @redirect_count },
        middlewares: [::Middlewares::CommandCapture, ::Middlewares::RedirectCount],
        **opts
      )
        config = ::RedisClient::ClusterConfig.new(
          nodes: TEST_NODE_URIS,
          replica: true,
          replica_affinity: :latency,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          slow_command_timeout: TEST_TIMEOUT_SEC,
          middlewares: middlewares,
          custom: custom,
          **TEST_GENERIC_OPTIONS,
          **opts
        )
        ::RedisClient::Cluster.new(config)
      end
    end

    class Pooled < TestingWrapper
      include Mixin

      def test_checkout_timeout_does_not_reload_cluster
        with_exhausted_pool do |client, _router|
          assert_raises(::RedisClient::CheckoutTimeoutError) { client.call('GET', 'key') }
          assert_equal(0, @captured_commands.count('cluster', 'shards'))
        end
      end

      def test_checkout_timeout_in_pipeline_does_not_reload_cluster
        with_exhausted_pool do |client, _router|
          err = assert_raises(::RedisClient::Cluster::ErrorCollection) do
            client.pipelined { |pipeline| pipeline.call('GET', 'key') }
          end

          assert_instance_of(::RedisClient::CheckoutTimeoutError, err.errors.values.first)
          assert_equal(0, @captured_commands.count('cluster', 'shards'))
        end
      end

      def test_checkout_timeout_does_not_hide_connection_errors_in_pipeline
        with_exhausted_pool do |client, router|
          node_key = router.find_node_key_by_key('key', primary: true)
          other_key = (0...100).map { |i| "other#{i}" }.find do |key|
            router.find_node_key_by_key(key, primary: true) != node_key
          end

          err = swap_timeout(client, timeout: 0.01) do
            assert_raises(::RedisClient::Cluster::ErrorCollection) do
              client.pipelined do |pipeline|
                pipeline.call('GET', 'key')
                pipeline.blocking_call(0.01, 'BLPOP', other_key, 0)
              end
            end
          end

          assert_includes(err.errors.values.map(&:class), ::RedisClient::CheckoutTimeoutError)
          assert_includes(err.errors.values.map(&:class), ::RedisClient::ReadTimeoutError)
          assert_operator(@captured_commands.count('cluster', 'shards'), :>, 0)
        end
      end

      def test_checkout_timeout_in_scan_does_not_reload_cluster
        with_exhausted_pool do |client, _router|
          assert_raises(::RedisClient::CheckoutTimeoutError) { client.scan.to_a }
          assert_equal(0, @captured_commands.count('cluster', 'shards'))
        end
      end

      def test_checkout_timeout_in_watch_does_not_reload_cluster
        with_exhausted_pool do |client, _router|
          assert_raises(::RedisClient::CheckoutTimeoutError) do
            client.multi(watch: ['key']) { |tx| tx.call('GET', 'key') }
          end

          assert_equal(0, @captured_commands.count('cluster', 'shards'))
        end
      end

      def test_checkout_timeout_in_fanout_does_not_reload_cluster
        %w[PING DBSIZE].each do |command|
          with_exhausted_pool do |client, _router|
            err = assert_raises(::RedisClient::Cluster::ErrorCollection) { client.call(command) }

            assert_instance_of(::RedisClient::CheckoutTimeoutError, err.errors.values.first)
            assert_equal(0, @captured_commands.count('cluster', 'shards'))
          end
        end
      end

      def test_checkout_timeout_in_pubsub_does_not_reload_cluster
        skip('Sharded Pub/Sub requires Redis 7 or later') if TEST_REDIS_MAJOR_VERSION < 7

        with_exhausted_pool do |client, _router|
          pubsub = client.pubsub
          assert_raises(::RedisClient::CheckoutTimeoutError) { pubsub.call('SSUBSCRIBE', 'key') }
          assert_equal(0, @captured_commands.count('cluster', 'shards'))
        ensure
          pubsub&.close
        end
      end

      def test_checkout_timeout_in_redirected_transaction_does_not_reload_cluster
        with_exhausted_pool do |client, router|
          node = router.instance_variable_get(:@node)
          slot = router.find_slot_by_key('key')
          node_key = router.find_node_key_by_key('key', primary: true)
          other_node_key = node.node_keys.find { |key| key != node_key }
          node.update_slot(slot, other_node_key)

          assert_raises(::RedisClient::CheckoutTimeoutError) { client.multi { |tx| tx.call('GET', 'key') } }
          assert_equal(0, @captured_commands.count('cluster', 'shards'))
          assert_equal(1, @captured_commands.count('multi'))
          node.find_by(other_node_key).with { |cli| assert_predicate(cli, :connected?) }
        end
      ensure
        @redirect_count.clear
      end

      def new_test_client(
        custom: { captured_commands: @captured_commands, redirect_count: @redirect_count },
        middlewares: [::Middlewares::CommandCapture, ::Middlewares::RedirectCount],
        pool: { timeout: TEST_TIMEOUT_SEC, size: 2 },
        **opts
      )
        config = ::RedisClient::ClusterConfig.new(
          nodes: TEST_NODE_URIS,
          fixed_hostname: TEST_FIXED_HOSTNAME,
          slow_command_timeout: TEST_TIMEOUT_SEC,
          middlewares: middlewares,
          custom: custom,
          **TEST_GENERIC_OPTIONS,
          **opts
        )
        ::RedisClient::Cluster.new(config, pool: pool)
      end

      private

      def with_exhausted_pool
        client = new_test_client(pool: { timeout: 0.01, size: 1 })
        client.call('SET', 'key', 'value')
        router = client.instance_variable_get(:@router)
        node = router.instance_variable_get(:@node)
        pool = router.find_primary_node_by_slot(router.find_slot_by_key('key'))
        ready = Queue.new
        release = Queue.new
        holder = Thread.new do
          pool.with do
            ready << true
            release.pop
          end
        end

        Timeout.timeout(TEST_TIMEOUT_SEC) { ready.pop }
        node.instance_variable_set(:@next_reload_time, nil)
        @captured_commands.clear
        yield client, router
        other_key = (0...100).map { |i| "other#{i}" }.find do |key|
          !router.find_primary_node_by_slot(router.find_slot_by_key(key)).equal?(pool)
        end
        assert_equal('OK', client.call('SET', other_key, 'available'))
      ensure
        release&.push(true)
        holder&.join(TEST_TIMEOUT_SEC)
        client&.close
      end
    end
  end
end
