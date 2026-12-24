require "./filesystem"
require "json"
require "./vhost"
require "./auth/base_user"

module LavinMQ
  class DeletedVHostStats
    {% for m in VHost::STATS_KEYS + VHost::DEAD_LETTER_KEYS + VHost::MQTT_PUBLISHED_KEYS %}
      @{{ m.id }} = Atomic(UInt64).new(0_u64)

      def {{ m.id }} : UInt64
        @{{ m.id }}.get(:relaxed)
      end
    {% end %}

    def add(vhost : VHost) : Nil
      {% for m in VHost::STATS_KEYS + VHost::DEAD_LETTER_KEYS + VHost::MQTT_PUBLISHED_KEYS %}
        @{{ m.id }}.add(vhost.{{ m.id }}_count, :relaxed)
      {% end %}
    end
  end

  class VHostStore
    include Enumerable({String, VHost})

    Log = LavinMQ::Log.for "vhost_store"

    getter deleted_stats = DeletedVHostStats.new
    # Set by the first MQTT client and never cleared; /metrics reads it from another fiber
    @mqtt_client_connected = Atomic(Bool).new(false)

    def mqtt_client_connected? : Bool
      @mqtt_client_connected.get(:relaxed)
    end

    def mqtt_client_connected! : Nil
      @mqtt_client_connected.set(true, :relaxed)
    end

    def initialize(@data_dir : String, @users : Auth::UserStore, @replicator : Clustering::Replication::Replicator?, @persister : Persister)
      @vhosts = Hash(String, VHost).new
      @vhosts_lock = Mutex.new
      @create_lock = Mutex.new
      @save_lock = Mutex.new
      load!
    end

    def []?(name : String) : VHost?
      @vhosts_lock.synchronize { @vhosts[name]? }
    end

    def [](name : String) : VHost
      @vhosts_lock.synchronize { @vhosts[name] }
    end

    def each_value(& : VHost ->) : Nil
      values.each { |v| yield v }
    end

    def has_key?(name : String) : Bool
      @vhosts_lock.synchronize { @vhosts.has_key?(name) }
    end

    def size : Int32
      @vhosts_lock.synchronize { @vhosts.size }
    end

    def values : Array(VHost)
      @vhosts_lock.synchronize { @vhosts.values }
    end

    def first_value? : VHost?
      @vhosts_lock.synchronize { @vhosts.first_value? }
    end

    def each(&)
      entries = @vhosts_lock.synchronize { @vhosts.to_a }
      entries.each do |kv|
        yield kv
      end
    end

    def create(name : String, user : Auth::BaseUser = @users.default_user, description = "", tags = Array(String).new(0), save : Bool = true,
               mqtt_default_group : Bool = true)
      if v = self[name]?
        return v
      end
      created = false
      vhost = @create_lock.synchronize do
        if existing = self[name]?
          next existing
        end
        v = VHost.new(name, @data_dir, @users, @replicator, @persister, description, tags, mqtt_default_group)
        Log.info { "Created vhost #{name}" }
        # Grant the creating user full permissions on the new vhost. Only local
        # users have stored permissions; OAuth users get theirs from token scopes.
        if local_user = @users[user.name]?
          unless local_user.find_permission(name)
            @users.add_permission(user.name, name, /.*/, /.*/, /.*/, save: save)
          end
        end
        @users.add_permission(@users.direct_user, name, /.*/, /.*/, /.*/, save: save)
        @vhosts_lock.synchronize { @vhosts[name] = v }
        created = true
        v
      end
      save! if created && save
      vhost
    end

    def delete(name) : VHost?
      if vhost = @vhosts_lock.synchronize { @vhosts.delete(name) }
        Log.info { "Deleting vhost #{name}" }
        @deleted_stats.add(vhost)
        @users.rm_vhost_permissions_for_all(name)
        vhost.delete
        Log.info { "Deleted vhost #{name}" }
        save!
        vhost
      end
    end

    def stop_links : Nil
      # Stop outbound links (federation upstreams and shovels) on every vhost
      # before tearing any vhost down. A link holds an AMQP client connection to
      # another vhost, so force-closing one vhost's connections while another
      # vhost's link is still live would close that link's socket from under it —
      # which the amqp-client read loop logs as "connection closed unexpectedly".
      # Stopping them first lets each link close cleanly against a live peer.
      WaitGroup.wait do |wg|
        each_value do |vhost|
          wg.spawn do
            vhost.stop_shovels
            vhost.stop_upstream_links
          end
        end
      end
    end

    def close
      WaitGroup.wait do |wg|
        each_value do |vhost|
          wg.spawn { vhost.close }
        end
      end
    end

    def to_json(json : JSON::Builder)
      json.array do
        each_value do |vhost|
          vhost.to_json(json)
        end
      end
    end

    private def load!
      path = File.join(@data_dir, "vhosts.json")
      if File.exists? path
        Log.debug { "Loading vhosts from file" }
        File.open(path) do |f|
          JSON.parse(f).as_a.each do |vhost|
            name = vhost["name"].as_s
            tags = vhost["tags"]?.try(&.as_a.map(&.to_s)) || [] of String
            description = vhost["description"]?.try &.as_s || ""
            v = VHost.new(name, @data_dir, @users, @replicator, @persister, description, tags)
            @vhosts_lock.synchronize { @vhosts[name] = v }
            @users.add_permission(@users.direct_user, name, /.*/, /.*/, /.*/)
          end
          @replicator.try &.register_file(f)
        end
      elsif Config.instance.load_definitions.empty?
        Log.debug { "Loading default vhosts" }
        create("/")
      end
      # Wait for vhosts to be loaded ("not closed")
      each_value &.closed.when_false.receive
      Log.debug { "#{size} vhosts loaded" }
    rescue ex
      Log.error(exception: ex) { "Failed to load vhosts" }
      raise ex
    end

    def save!
      Log.debug { "Saving vhosts to file" }
      path = File.join(@data_dir, "vhosts.json")
      # Serialize saves so concurrent create/delete don't race on the shared
      # `.tmp` file and fail the rename.
      @save_lock.synchronize do
        FileSystem.replace(path) { |f| to_pretty_json(f) }
      end
      @replicator.try &.replace_file path
    end
  end
end
