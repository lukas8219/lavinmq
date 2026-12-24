require "../filesystem"
require "json"
require "./user"

module LavinMQ
  module Auth
    class UserStore
      include Enumerable({String, User})
      private DIRECT_USER = "__direct"
      Log         = LavinMQ::Log.for "user_store"

      def self.hidden?(name)
        DIRECT_USER == name
      end

      @save_lock = Mutex.new
      @users_lock = Mutex.new

      def initialize(@data_dir : String, @replicator : Clustering::Replication::Replicator?)
        @users = Hash(String, User).new
        load!
      end

      def []?(name : String) : User?
        @users_lock.synchronize { @users[name]? }
      end

      def [](name : String) : User
        @users_lock.synchronize { @users[name] }
      end

      def each_value(& : User ->) : Nil
        users = @users_lock.synchronize { @users.values }
        users.each { |u| yield u }
      end

      def size : Int32
        @users_lock.synchronize { @users.size }
      end

      def values : Array(User)
        @users_lock.synchronize { @users.values }
      end

      def each(&)
        entries = @users_lock.synchronize { @users.to_a }
        entries.each do |kv|
          yield kv
        end
      end

      # Adds a user to the use store
      def create(name, password, tags = Array(Tag).new, save = true)
        if user = self[name]?
          return user
        end
        user = User.create(name, password, "SHA256", tags)
        existing = @users_lock.synchronize do
          if u = @users[name]?
            u
          else
            @users[name] = user
            nil
          end
        end
        return existing if existing
        Log.info { "Created user=#{name}" }
        save! if save
        user
      end

      def add(name, password_hash, password_algorithm, tags = Array(Tag).new, save = true)
        user = User.new(name, password_hash, password_algorithm, tags)
        @users_lock.synchronize { @users[name] = user }
        save! if save
        user
      end

      def add_permission(user : User, vhost, config, read, write, save = true)
        add_permission(user.name, vhost, config, read, write, save)
      end

      def add_permission(user, vhost, config, read, write, save = true)
        perm = {config: config, read: read, write: write}
        u = self[user]
        return perm unless u.set_permission(vhost, perm)
        u.clear_permissions_cache
        save! if save
        perm
      end

      def rm_permission(user, vhost)
        u = self[user]
        if perm = u.delete_permission(vhost)
          u.clear_permissions_cache
          Log.info { "Removed permissions for user=#{user} on vhost=#{vhost}" }
          save!
          perm
        end
      end

      def rm_vhost_permissions_for_all(vhost)
        values.each do |user|
          user.delete_permission(vhost)
          user.clear_permissions_cache
        end
        save!
      end

      def delete(name, save = true) : User?
        return if name == DIRECT_USER
        if user = @users_lock.synchronize { @users.delete(name) }
          user.clear_permissions
          user.clear_permissions_cache
          Log.info { "Deleted user=#{name}" }
          save! if save
          user
        end
      end

      def default_user : User
        users = values
        users.each do |u|
          if u.tags.includes?(Tag::Administrator) && !u.hidden?
            return u
          end
        end
        users.each do |u|
          if u.tags.includes?(Tag::Administrator)
            return u
          end
        end
        raise "No user with administrator privileges found"
      end

      def to_json(json : JSON::Builder)
        json.array do
          each_value do |user|
            next if user.hidden?
            user.to_json(json)
          end
        end
      end

      def direct_user
        self[DIRECT_USER]
      end

      private def load!
        path = File.join(@data_dir, "users.json")
        if File.exists? path
          Log.debug { "Loading users from file" }
          File.open(path) do |f|
            Array(User).from_json(f) do |user|
              @users_lock.synchronize { @users[user.name] = user }
            end
            @replicator.try &.register_file f
          end
        elsif Config.instance.load_definitions.empty?
          Log.debug { "Loading default users" }
          create_default_user
        end
        create_direct_user
        Log.debug { "#{size} users loaded" }
      rescue ex
        Log.error(exception: ex) { "Failed to load users" }
        raise ex
      end

      private def create_default_user
        add(Config.instance.default_user, Config.instance.default_password_hash.to_s, "SHA256", tags: [Tag::Administrator], save: false)
        add_permission(Config.instance.default_user, "/", /.*/, /.*/, /.*/)
        save!
      end

      private def create_direct_user
        direct = User.create_hidden_user(DIRECT_USER)
        direct.set_permission("/", {config: /.*/, read: /.*/, write: /.*/})
        @users_lock.synchronize { @users[DIRECT_USER] = direct }
      end

      def save!
        Log.debug { "Saving users to file" }
        path = File.join(@data_dir, "users.json")
        # Serialize saves so concurrent user add/delete don't race on the shared
        # `.tmp` file and fail the rename.
        @save_lock.synchronize do
          FileSystem.replace(path) { |f| to_pretty_json(f) }
        end
        @replicator.try &.replace_file path
      end
    end
  end
end
