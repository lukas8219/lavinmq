require "../spec_helper"

lib LibSSL
  SSL_KEY_UPDATE_REQUESTED = 1
  fun ssl_key_update = SSL_key_update(s : SSL, updatetype : Int32) : Int32
  fun ssl_do_handshake = SSL_do_handshake(s : SSL) : Int32
end

private def open_loopback_tls_pair : {TCPSocket, TCPSocket, OpenSSL::SSL::Socket::Server, OpenSSL::SSL::Socket::Client}
  server_ctx = OpenSSL::SSL::Context::Server.new
  server_ctx.certificate_chain = "spec/resources/server_certificate.pem"
  server_ctx.private_key = "spec/resources/server_key.pem"

  client_ctx = OpenSSL::SSL::Context::Client.new
  client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE

  tcp_server = TCPServer.new("127.0.0.1", 0)
  port = tcp_server.local_address.port

  accepted = Channel(TCPSocket).new(1)
  spawn { accepted.send(tcp_server.accept) }

  client_tcp = TCPSocket.new("127.0.0.1", port)
  server_tcp = accepted.receive
  tcp_server.close

  {server_tcp, client_tcp}.each do |sock|
    sock.tcp_nodelay = true
    sock.read_timeout = 500.milliseconds
    sock.write_timeout = 500.milliseconds
  end

  server_ssl_ch = Channel(OpenSSL::SSL::Socket::Server).new(1)
  spawn { server_ssl_ch.send(OpenSSL::SSL::Socket::Server.new(server_tcp, server_ctx)) }
  client_ssl = OpenSSL::SSL::Socket::Client.new(client_tcp, client_ctx)
  server_ssl = server_ssl_ch.receive

  {server_tcp, client_tcp, server_ssl, client_ssl}
end

private def ssl_send_frames(
  label : String,
  socket : OpenSSL::SSL::Socket,
  frames : Int32,
  payload : Bytes,
  done : Channel(String?),
  lock : Mutex? = nil,
  key_update_every : Int32 = 0,
) : Nil
  buf = Bytes.new(payload.size)
  frames.times do |i|
    if key_update_every > 0 && i > 0 && (i % key_update_every).zero?
      # Valid RFC 8446 TLS 1.3 post-handshake KeyUpdate from the peer causes
      # OpenSSL's SSL_read on the server to mutate SSL/BIO state while SSL_write
      # runs concurrently on another Parallel worker thread.
      LibSSL.ssl_key_update(socket.@ssl, LibSSL::SSL_KEY_UPDATE_REQUESTED)
      LibSSL.ssl_do_handshake(socket.@ssl)
    end
    buf.copy_from(payload)
    IO::ByteFormat::BigEndian.encode(i.to_u32, buf[0, 4])
    if lock
      lock.synchronize do
        socket.write(buf)
        socket.flush
      end
    else
      socket.write(buf)
      socket.flush
    end
  end
  done.send(nil)
rescue ex
  done.send("#{label} #{ex.class}: #{ex.message}")
end

private def ssl_recv_frames(
  label : String,
  socket : OpenSSL::SSL::Socket,
  frames : Int32,
  expected : Bytes,
  done : Channel(String?),
) : Nil
  buf = Bytes.new(expected.size)
  frames.times do |i|
    socket.read_fully(buf)
    seq = IO::ByteFormat::BigEndian.decode(UInt32, buf[0, 4])
    raise "#{label} seq mismatch: expected #{i}, got #{seq}" if seq != i.to_u32
    raise "#{label} payload corruption at frame #{i}" if buf[4..] != expected[4..]
  end
  done.send(nil)
rescue ex
  done.send("#{label} #{ex.class}: #{ex.message}")
end

private def collect_ssl_errors(
  done : Channel(String?),
  server_tcp : TCPSocket,
  client_tcp : TCPSocket,
) : Array(String)
  errors = [] of String
  4.times do
    select
    when err = done.receive
      if err
        errors << err
        server_tcp.close unless server_tcp.closed?
        client_tcp.close unless client_tcp.closed?
      end
    when timeout(1500.milliseconds)
      errors << "timed out waiting for concurrent SSL fibers"
      server_tcp.close unless server_tcp.closed?
      client_tcp.close unless client_tcp.closed?
      break
    end
  end
  server_tcp.close unless server_tcp.closed?
  client_tcp.close unless client_tcp.closed?
  errors
end

private def run_single_ssl_rw_round(frames : Int32, frame_size : Int32, key_update_every : Int32) : String?
  server_tcp, client_tcp, server_ssl, client_ssl = open_loopback_tls_pair
  tls_info = "#{server_ssl.tls_version}/#{server_ssl.cipher}"

  payload_s2c = Bytes.new(frame_size) { |i| (i & 0xff).to_u8 }
  payload_c2s = Bytes.new(frame_size) { |i| ((i ^ 0xaa) & 0xff).to_u8 }

  # Match LavinMQ's AMQP::Client / MQTT::Client locking model:
  # writes/flushes are serialized by a write lock, while reads run unlocked
  # on a separate fiber in a multi-worker Parallel execution context.
  server_exec = Fiber::ExecutionContext::Parallel.new("ssl-mt-rw", 4)
  write_lock = Mutex.new(:checked)

  # Keep the client SSL socket on a single-threaded execution context so any
  # concurrent SSL_read/SSL_write failure originates only from the server socket.
  client_exec = Fiber::ExecutionContext::Parallel.new("ssl-client-st", 1)

  done = Channel(String?).new(4)
  server_exec.spawn { ssl_send_frames("server_write", server_ssl, frames, payload_s2c, done, write_lock) }
  server_exec.spawn { ssl_recv_frames("server_read", server_ssl, frames, payload_c2s, done) }
  client_exec.spawn do
    ssl_send_frames("client_write", client_ssl, frames, payload_c2s, done, key_update_every: key_update_every)
  end
  client_exec.spawn { ssl_recv_frames("client_read", client_ssl, frames, payload_s2c, done) }

  errors = collect_ssl_errors(done, server_tcp, client_tcp)
  errors.empty? ? nil : "[#{tls_info}] #{errors.join("; ")}"
end

private def run_concurrent_ssl_rw_child(rounds : Int32, frames : Int32, frame_size : Int32, key_update_every : Int32) : NoReturn
  rounds.times do
    if err = run_single_ssl_rw_round(frames, frame_size, key_update_every)
      FileUtils.rm_rf DEFAULT_SPEC_DATA_DIR
      STDERR.puts(err)
      STDERR.flush
      LibC._exit(1)
    end
  end
  FileUtils.rm_rf DEFAULT_SPEC_DATA_DIR
  LibC._exit(0)
rescue ex
  FileUtils.rm_rf DEFAULT_SPEC_DATA_DIR
  STDERR.puts("child #{ex.class}: #{ex.message}")
  STDERR.flush
  LibC._exit(1)
end

if ENV["LAVINMQ_BUG16_CHILD"]? == "1"
  run_concurrent_ssl_rw_child(rounds: 10, frames: 2_000, frame_size: 256, key_update_every: 10)
end

describe OpenSSL::SSL::Socket do
  it "does not fail when SSL_read and SSL_write execute concurrently on Parallel threads" do
    exe = Process.executable_path || raise "missing Process.executable_path"
    err_read, err_write = IO.pipe(read_blocking: true, write_blocking: true)

    # Re-exec the compiled spec binary instead of LibC.fork (Process.fork was
    # removed in Crystal 1.22.3) so the child has a fresh event loop and GC,
    # while still isolating any OpenSSL SIGSEGV/abort from the spec runner.
    process = Process.new(
      exe,
      env: {"LAVINMQ_BUG16_CHILD" => "1"},
      output: Process::Redirect::Close,
      error: err_write,
    )
    err_write.close

    status_ch = Channel(Process::Status).new(1)
    spawn { status_ch.send(process.wait) }

    status = select
    when s = status_ch.receive
      s
    when timeout(3.seconds)
      Process.signal(Signal::KILL, process.pid)
      status_ch.receive
    end

    detail = err_read.gets_to_end.strip
    err_read.close

    status.success?.should be_true,
      "Expected concurrent server SSL_read/SSL_write to succeed, got #{status.exit_reason} " \
      "(exit=#{status.exit_code?}, signal=#{status.exit_signal?}): #{detail}"
  end
end
