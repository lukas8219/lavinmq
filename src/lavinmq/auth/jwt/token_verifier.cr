require "../../config/oauth_provider_config"
require "./jwt"
require "./public_keys"
require "./jwks_fetcher"
require "openssl"
require "http/client"
require "./lib_crypto_ext"
require "./token_claim"

module LavinMQ
  module Auth
    module JWT
      # OAuth 2.0 / OpenID Connect authenticator for LavinMQ.
      #
      # Clients authenticate by providing a JWT token (RS256-signed) as the password field during
      # AMQP/MQTT connection. The username field is used for logging only - authorization is
      # based on permissions/scopes extracted from the JWT token.
      #
      # Verification flow:
      # 1. Prevalidate: Check JWT format, algorithm (RS256), and expiration
      # 2. Verify signature: Decode JWT using OAuth provider's public keys (from JWKS)
      # 3. Validate claims: Check issuer and optionally audience match configuration
      # 4. Extract permissions: Parse scopes/roles and map to LavinMQ permissions
      #
      # Token refresh: Clients send UpdateSecret frame with new JWT to update permissions
      # without reconnecting. Username stays the same, only permissions/expiration are updated.
      #
      # Public Key caching: Public keys are managed by a background fiber that periodically
      # refreshes them based on TTL. Verification uses cached keys, blocking on a
      # rate-limited on-demand fetch only until the first fetch has succeeded.
      #
      # Security: Only RS256 accepted (prevents algorithm confusion), issuer/audience
      # validation prevents accepting tokens from untrusted or unintended sources, fails
      # closed on any error.
      class TokenVerifier
        Log = LavinMQ::Log.for "oauth2"

        # Everything a verification depends on. A verification reads @state
        # once under @state_lock, so each token is checked entirely against
        # either the old or the new provider settings, even when ensure_keys
        # blocks while a reload runs.
        private class State
          getter provider : OAuthProviderConfig
          getter parser : TokenParser
          getter fetcher : JWKSFetcher
          getter expected_issuer : String

          def initialize(@provider : OAuthProviderConfig, @fetcher : JWKSFetcher)
            @parser = TokenParser.new(@provider)
            @expected_issuer = @provider.issuer_url.to_s.chomp("/")
          end
        end

        @state_lock = Mutex.new
        @disabled = false

        def initialize(provider : OAuthProviderConfig, fetcher : JWKSFetcher)
          @state = State.new(provider, fetcher)
        end

        def fetcher : JWKSFetcher
          @state_lock.synchronize { @state.fetcher }
        end

        # Applies reloaded provider settings. The issuer is bound to the
        # fetcher, so it's replaced when the issuer changes. A changed JWKS cache
        # TTL is applied to the current fetcher, keeping its keys, and takes
        # effect at the next refresh. The verifier itself is kept, as OAuthUsers
        # hold it for UpdateSecret. Without a provider (the issuer was removed
        # from the config) the current settings are kept.
        def reload(provider : OAuthProviderConfig?) : Nil
          state = @state_lock.synchronize { @state }
          unless provider
            Log.warn { "oauth issuer removed from the config, keeping the current OAuth settings" }
            return
          end
          if provider.issuer_url.to_s.chomp("/") == state.fetcher.issuer_url
            state.fetcher.default_cache_ttl = provider.jwks_cache_ttl
            new_state = State.new(provider, state.fetcher)
            @state_lock.synchronize { @state = new_state }
            return
          end
          Log.info { "OAuth issuer changed, refetching JWKS from #{provider.issuer_url}" }
          fetcher = JWKSFetcher.new(provider.issuer_url, provider.jwks_cache_ttl)
          fetcher.start_refresh_loop
          new_state = State.new(provider, fetcher)
          old_fetcher = @state_lock.synchronize do
            prev = @state.fetcher
            @state = new_state
            prev
          end
          old_fetcher.cleanup
        end

        def parse_token(token : String) : TokenClaim
          state = @state_lock.synchronize { @state }
          state.parser.parse(verify_token(token, state))
        end

        # Stops the JWKS fetcher and rejects all tokens from now on, e.g. token
        # refreshes from connections authenticated before OAuth was disabled.
        def disable : Nil
          fetcher = @state_lock.synchronize do
            @disabled = true
            @state.fetcher
          end
          fetcher.cleanup
        end

        def verify_token(token : String) : Token
          verify_token(token, @state_lock.synchronize { @state })
        end

        private def disabled? : Bool
          @state_lock.synchronize { @disabled }
        end

        private def verify_token(token : String, state : State) : Token
          raise JWT::VerificationError.new("OAuth authentication is disabled") if disabled?
          prevalidate_token(token)
          # After prevalidation so malformed tokens can't trigger network fetches
          state.fetcher.ensure_keys
          # ensure_keys can block on a fetch, during which OAuth may be disabled
          raise JWT::VerificationError.new("OAuth authentication is disabled") if disabled?
          verified_token = state.fetcher.public_keys.decode(token)
          payload = verified_token.payload
          validate_issuer(payload, state.expected_issuer)
          validate_audience(payload, state.provider) if state.provider.verify_aud?
          verified_token
        end

        private def prevalidate_token(token : String)
          # JWT tokens always start with "ey" (base64 encoded JSON header)
          raise JWT::PasswordFormatError.new unless token.starts_with?("ey")

          parts = token.split('.', 4)
          raise JWT::DecodeError.new("Invalid JWT format") unless parts.size == 3

          header = JWT::RS256Parser.decode_header(token)
          raise JWT::DecodeError.new("Expected RS256, got #{header.alg}") unless header.alg == "RS256"

          payload_str = JWT::RS256Parser.base64url_decode(parts[1])
          payload = JWT::Payload.from_json(payload_str)
          exp = payload.exp
          raise JWT::DecodeError.new("Missing exp claim in token") unless exp
          raise JWT::VerificationError.new("Token has expired") if unix_time(exp, "exp") <= RoughTime.utc

          # Validate iat (Issued At) - reject tokens issued in the future
          # Allow 200ms tolerance for clock skew between the issuer and us
          if iat = payload.iat
            raise JWT::DecodeError.new("Token issued in the future") if unix_time(iat, "iat") > RoughTime.utc + 0.2.seconds
          end

          # Validate nbf (Not Before) - RFC 7519 Section 4.1.5:
          # "if the 'nbf' claim is present... the JWT MUST NOT be accepted for processing"
          if nbf = payload.nbf
            raise JWT::DecodeError.new("Token not yet valid") if unix_time(nbf, "nbf") > RoughTime.utc
          end
        end

        private def unix_time(seconds : Int64, claim : String) : Time
          Time.unix(seconds)
        rescue OverflowError | ArgumentError
          raise JWT::DecodeError.new("Invalid #{claim} claim in token")
        end

        protected def validate_issuer(payload : JWT::Payload, expected_issuer = @state_lock.synchronize { @state.expected_issuer })
          issuer = payload.iss
          raise JWT::DecodeError.new("Missing or invalid iss claim in token") unless issuer

          if issuer.chomp("/") != expected_issuer
            raise JWT::VerificationError.new("Token issuer does not match the expected issuer")
          end
        end

        private def validate_audience(payload : JWT::Payload, provider = @state.provider)
          aud = payload.aud
          raise JWT::VerificationError.new("Missing aud claim in token") unless aud

          audiences = payload.audiences
          raise JWT::DecodeError.new("Invalid aud claim format") unless audiences

          expected = provider.audience || provider.resource_server_id

          # RFC 7519 Section 4.1.3: if the token has an audience claim and we have
          # no expected audience configured, reject it
          if expected.nil?
            raise JWT::DecodeError.new("Token contains audience claim but no expected audience is configured")
          end

          unless audiences.includes?(expected)
            raise JWT::VerificationError.new("Token audience does not match expected value")
          end
        end
      end
    end
  end
end
