require "./base_user"

module LavinMQ
  module Auth
    class OAuthUser < BaseUser
      getter name : String

      @token_updated = Channel(Nil).new
      @lock = Mutex.new

      def initialize(@name : String, @tags : Array(Tag), @permissions : Hash(String, Permissions),
                     @expires_at : Time, @verifier : JWT::TokenVerifier)
      end

      def tags : Array(Tag)
        @lock.synchronize { @tags }
      end

      def permissions : Hash(String, Permissions)
        @lock.synchronize { @permissions }
      end

      def token_lifetime : Time::Span
        expires_at = @lock.synchronize { @expires_at }
        v = expires_at - RoughTime.utc
        v.negative? ? 0.seconds : v
      end

      def on_expiration(&block)
        spawn(name: "OAuthUser#on_expiration") do
          loop do
            select
            when @token_updated.receive
              next
            when timeout(token_lifetime)
              block.call
              break
            end
          end
        rescue Channel::ClosedError
          # Channel closed, exit gracefully
        ensure
          # Close the channel when the watcher exits so a later refresh (e.g. a
          # post-expiry UpdateSecret) can't block forever on a receiverless send.
          @token_updated.close
        end
      end

      def cleanup
        @token_updated.close
      end

      def refresh(new_secret : String)
        claims = @verifier.parse_token(new_secret)

        # Verify the username matches to prevent token substitution attacks
        if claims.username != @name
          raise JWT::VerificationError.new("Token username mismatch: expected '#{@name}', got '#{claims.username}'")
        end

        # Update authorization and expiration atomically (trust new token)
        @lock.synchronize do
          @tags = claims.tags
          @permissions = claims.permissions
          @expires_at = claims.expires_at
        end
        clear_permissions_cache
        @token_updated.send nil
      rescue Channel::ClosedError
        # The on_expiration watcher already exited (token expired, connection
        # closing), so there is nothing to notify.
      end

      def details_tuple
        perms = @lock.synchronize { @permissions }
        user_details.merge(permissions: perms)
      end

      def find_permission(vhost : String) : Permissions?
        perms = @lock.synchronize { @permissions }
        perms[vhost]? || perms.find { |pattern, _| wildcard_match?(pattern, vhost) }.try(&.[1])
      end

      private def wildcard_match?(pattern : String, value : String) : Bool
        return true if pattern == "*"
        return pattern == value unless pattern.includes?('*')

        parts = pattern.split('*')
        pos = 0

        parts.each_with_index do |part, i|
          next if part.empty?

          if i == 0
            # First part must match at the beginning
            return false unless value.starts_with?(part)
            pos = part.size
          elsif i == parts.size - 1
            # Last part must match at the end
            return false unless value.ends_with?(part)
            return false if value.size - part.size < pos
          else
            # Middle parts just need to be found after current position
            idx = value.index(part, pos)
            return false if idx.nil?
            pos = idx + part.size
          end
        end

        true
      end
    end
  end
end
