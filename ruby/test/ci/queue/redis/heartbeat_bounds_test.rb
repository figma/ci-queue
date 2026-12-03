# frozen_string_literal: true

require 'test_helper'
require 'minitest/queue/runner'

module CI
  module Queue
    module Redis
      class HeartbeatBoundsTest < Minitest::Test
        def build_worker(**config_opts)
          config = CI::Queue::Configuration.new(
            build_id: '42',
            worker_id: '1',
            heartbeat_interval: 0.02,
            **config_opts
          )
          worker = CI::Queue::Redis::Worker.new('redis://localhost:6379', config)
          worker.define_singleton_method(:ensure_connection_and_script) { |_script| true }
          heartbeats = []
          worker.define_singleton_method(:heartbeat) do |test_id|
            heartbeats << [test_id, CI::Queue.time_now.to_f]
            true
          end
          [worker, heartbeats]
        end

        def test_heartbeat_stops_after_max_duration_even_with_progress
          worker, heartbeats = build_worker(heartbeat_max_duration: 0.08)

          worker.send(:with_heartbeat, 'SuiteA:chunk_0') do
            10.times do
              sleep 0.02
              worker.record_heartbeat_progress
            end
          end

          refute_empty heartbeats
          assert_operator heartbeats.size, :<=, 4, "Expected heartbeats to stop after max_duration, got #{heartbeats.size}"
        end

        def test_heartbeat_stops_after_idle_timeout_without_progress
          worker, heartbeats = build_worker(heartbeat_idle_timeout: 0.06)

          worker.send(:with_heartbeat, 'SuiteB:chunk_0', check_idle: true) do
            sleep 0.2
          end

          assert_operator heartbeats.size, :<=, 3, "Expected heartbeats to stop after idle timeout, got #{heartbeats.size}"
        end

        def test_heartbeat_idle_timeout_ignored_for_non_chunk_tests
          worker, heartbeats = build_worker(heartbeat_idle_timeout: 0.04)

          worker.send(:with_heartbeat, 'SuiteE#test_slow', check_idle: false) do
            sleep 0.14
          end

          assert_operator heartbeats.size, :>=, 4, "Expected idle timeout to not cap non-chunk test, got #{heartbeats.size}"
        end

        def test_heartbeat_continues_when_progress_is_recorded
          worker, heartbeats = build_worker(heartbeat_idle_timeout: 0.08)

          worker.send(:with_heartbeat, 'SuiteC:chunk_0', check_idle: true) do
            8.times do
              sleep 0.03
              worker.record_heartbeat_progress
            end
          end

          assert_operator heartbeats.size, :>=, 6, "Expected heartbeats to continue with progress, got #{heartbeats.size}"
        end

        def test_heartbeat_unbounded_by_default
          worker, heartbeats = build_worker

          worker.send(:with_heartbeat, 'SuiteD:chunk_0') do
            sleep 0.14
          end

          assert_operator heartbeats.size, :>=, 4, "Expected unbounded heartbeats by default, got #{heartbeats.size}"
        end

        def test_runner_parses_heartbeat_bound_flags
          runner = Minitest::Queue::Runner.new(
            ['--queue', 'redis://localhost:6379', '--heartbeat-max-duration', '420', '--heartbeat-idle-timeout', '120', 'run']
          )
          runner.send(:parse, runner.instance_variable_get(:@argv))
          config = runner.send(:queue_config)
          assert_equal 420.0, config.heartbeat_max_duration
          assert_equal 120.0, config.heartbeat_idle_timeout
        end
      end
    end
  end
end
