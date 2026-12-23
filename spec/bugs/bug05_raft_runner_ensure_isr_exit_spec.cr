require "../spec_helper"
require "../../src/lavinmq/clustering/raft_runner"

private alias Bug05Raft = LavinMQ::Clustering::Raft

private class Bug05ServeRunner < LavinMQ::Clustering::RaftRunner
  def call_serve_as_leader(role : Bug05Raft::Node::Lead, service : LavinMQ::BrokerService) : Bug05Raft::Transfer?
    serve_as_leader(role, service)
  end
end

describe LavinMQ::Clustering::RaftRunner do
  it "does not exit(3) from ensure_in_isr! when leadership is lost and ISR narrows during stop_following" do
    with_datadir do |data_dir|
      listener = TCPServer.new("127.0.0.1", 0)
      local_port = listener.local_address.port
      membership = Bug05Raft::Membership.new(
        Set{1, 2, 3},
        {
          1 => "127.0.0.1:#{local_port}",
          2 => "127.0.0.1:2",
          3 => "127.0.0.1:3",
        }
      )
      snapshot = Bug05Raft::Snapshot.new(1_i64, 1_i64, Set{1, 2, 3}, membership)
      state = Bug05Raft::HardState.new(1_i64, nil, snapshot, [] of Bug05Raft::Entry, 1)
      Bug05Raft::Storage.new(data_dir).save(state)

      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering = true
      config.clustering_bind = "127.0.0.1"
      config.clustering_port = 0
      config.clustering_advertised_uri = "tcp://127.0.0.1:#{local_port}"
      config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
      config.clustering_secret = "bug05-secret"
      config.clustering_election_timeout = 5000
      config.clustering_heartbeat_interval = 1000
      config.metrics_http_port = -1
      config.amqp_port = config.http_port = config.mqtt_port = 0
      config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""

      runner = Bug05ServeRunner.new(config)
      service = SpecService.new { }

      begin
        runner.raft_node.run(listener, config.clustering_secret)

        # Drive node 1 through a real election to Lead(2) with committed_isr = {1, 2, 3}.
        runner.raft_node.deliver(Bug05Raft::AppendEntries.new(
          from: 2, term: 1_i64, leader_uri: "tcp://127.0.0.1:2",
          prev_index: 1_i64, prev_term: 1_i64, entries: [] of Bug05Raft::Entry, commit: 1_i64
        ))
        runner.raft_node.deliver(Bug05Raft::TimeoutNow.new(from: 2, term: 1_i64))
        wait_for(5.seconds) { runner.raft_node.term == 2_i64 }

        runner.raft_node.deliver(Bug05Raft::VoteResponse.new(
          from: 2, term: 2_i64, granted: true, pre_vote: false
        ))
        wait_for(5.seconds) { runner.raft_node.leader? }

        runner.raft_node.deliver(Bug05Raft::AppendResponse.new(
          from: 2, term: 2_i64, success: true, match_index: 2_i64
        ))
        role = Bug05Raft::Node::Lead.new(2_i64)
        wait_for(5.seconds) { runner.raft_node.role == role }
        runner.raft_node.committed_isr.should eq Set{1, 2, 3}

        leadership_lost = runner.raft_node.leadership_lost(role.term).should_not be_nil

        # While stop_following runs (before ensure_in_isr!), node 2 takes over in term 3
        # and installs a committed snapshot whose ISR excludes node 1.
        triggered = false
        service.on_hold = -> do
          unless triggered
            triggered = true
            narrowed = Bug05Raft::Snapshot.new(5_i64, 3_i64, Set{2, 3}, membership)
            runner.raft_node.deliver(Bug05Raft::InstallSnapshot.new(
              from: 2, term: 3_i64, leader_uri: "tcp://127.0.0.1:2", snapshot: narrowed
            ))
            wait_for(5.seconds) do
              leadership_lost.closed? &&
                runner.raft_node.role != role &&
                runner.raft_node.committed_isr == Set{2, 3}
            end
          end
          nil
        end

        exited_with = nil
        result = begin
          runner.call_serve_as_leader(role, service)
        rescue ex : SpecExit
          exited_with = ex.code
          nil
        end

        # Expect graceful StaleLeadership step-down; unpatched ensure_in_isr! calls exit 3.
        exited_with.should be_nil, "Expected graceful step-down (StaleLeadership), but ensure_in_isr! called exit #{exited_with}"
        result.should be_nil
      ensure
        runner.shutdown(service)
        listener.close rescue nil
      end
    end
  end
end
