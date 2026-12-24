module LavinMQ
  module Auth
    record PermissionKey, vhost : String, name : String

    class PermissionCache
      @cache = Hash(PermissionKey, Bool).new
      @revision = 0_u32
      @lock = Mutex.new

      def revision : UInt32
        @lock.synchronize { @revision }
      end

      def revision=(value : UInt32) : UInt32
        @lock.synchronize { @revision = value }
      end

      def []?(key : PermissionKey) : Bool?
        @lock.synchronize { @cache[key]? }
      end

      def []=(key : PermissionKey, value : Bool) : Bool
        @lock.synchronize { @cache[key] = value }
      end

      def clear : Nil
        @lock.synchronize { @cache.clear }
      end

      def size : Int32
        @lock.synchronize { @cache.size }
      end

      def sync_revision(revision : UInt32) : Nil
        @lock.synchronize do
          if @revision != revision
            @cache.clear
            @revision = revision
          end
        end
      end

      def store_if_revision(revision : UInt32, key : PermissionKey, value : Bool) : Nil
        @lock.synchronize do
          return unless @revision == revision
          @cache[key] = value
        end
      end
    end
  end
end
