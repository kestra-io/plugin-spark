package io.kestra.plugin.spark.resume;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

// In-process forward HTTP proxy that answers 407 until it receives the right Basic Proxy-Authorization, then relays to the target
public class StubBasicAuthProxy implements AutoCloseable {
    private final ServerSocket serverSocket;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final String expectedAuthorization;

    public final List<String> relayed = new CopyOnWriteArrayList<>();
    public final List<String> refused = new CopyOnWriteArrayList<>();

    public StubBasicAuthProxy(String username, String password) throws IOException {
        this.expectedAuthorization = "Basic " + Base64.getEncoder().encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
        this.serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        this.executor.submit(this::acceptLoop);
    }

    public int port() {
        return serverSocket.getLocalPort();
    }

    private void acceptLoop() {
        while (!serverSocket.isClosed()) {
            try {
                var socket = serverSocket.accept();
                executor.submit(() -> serve(socket));
            } catch (IOException e) {
                return;
            }
        }
    }

    private void serve(Socket socket) {
        try (socket) {
            var in = new BufferedInputStream(socket.getInputStream());
            var out = socket.getOutputStream();

            // keep-alive: the client reuses the connection after the 407 challenge
            while (true) {
                var requestLine = readLine(in);
                if (requestLine == null || requestLine.isEmpty()) {
                    return;
                }

                var headers = new LinkedHashMap<String, String>();
                String line;
                while ((line = readLine(in)) != null && !line.isEmpty()) {
                    var separator = line.indexOf(':');
                    headers.put(line.substring(0, separator).trim().toLowerCase(), line.substring(separator + 1).trim());
                }
                var body = "chunked".equalsIgnoreCase(headers.get("transfer-encoding"))
                    ? readChunked(in)
                    : in.readNBytes(Integer.parseInt(headers.getOrDefault("content-length", "0")));

                var parts = requestLine.split(" ");
                if ("CONNECT".equals(parts[0])) {
                    if (!expectedAuthorization.equals(headers.get("proxy-authorization"))) {
                        refused.add("CONNECT " + parts[1]);
                        write(out, 407, "Proxy Authentication Required", Map.of("Proxy-Authenticate", "Basic realm=\"stub\""), new byte[0]);
                        continue;
                    }
                    relayed.add("CONNECT " + parts[1]);
                    tunnel(socket, parts[1]);
                    return;
                }
                var label = parts[0] + " " + URI.create(parts[1]).getPath();
                if (!expectedAuthorization.equals(headers.get("proxy-authorization"))) {
                    refused.add(label);
                    write(out, 407, "Proxy Authentication Required", Map.of("Proxy-Authenticate", "Basic realm=\"stub\""), new byte[0]);
                    continue;
                }

                relayed.add(label);
                relay(out, parts[0], URI.create(parts[1]), headers, body);
            }
        } catch (IOException e) {
            // the client closed the connection
        }
    }

    private void tunnel(Socket client, String hostPort) throws IOException {
        var separator = hostPort.lastIndexOf(':');
        try (var target = new Socket(hostPort.substring(0, separator), Integer.parseInt(hostPort.substring(separator + 1)))) {
            client.getOutputStream().write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.UTF_8));
            client.getOutputStream().flush();
            var upstream = executor.submit(() ->
            {
                try {
                    client.getInputStream().transferTo(target.getOutputStream());
                } catch (IOException e) {
                    // closed
                }
            });
            target.getInputStream().transferTo(client.getOutputStream());
            upstream.cancel(true);
        }
    }

    private static void relay(OutputStream out, String method, URI target, Map<String, String> headers, byte[] body) throws IOException {
        var connection = (HttpURLConnection) target.toURL().openConnection();
        connection.setRequestMethod(method);
        if (headers.containsKey("content-type")) {
            connection.setRequestProperty("Content-Type", headers.get("content-type"));
        }
        if (body.length > 0) {
            connection.setDoOutput(true);
            connection.getOutputStream().write(body);
        }

        var code = connection.getResponseCode();
        try (var response = code >= 400 ? connection.getErrorStream() : connection.getInputStream()) {
            write(out, code, "Relayed", Map.of("Content-Type", "application/json;charset=utf-8"), response == null ? new byte[0] : response.readAllBytes());
        }
    }

    private static void write(OutputStream out, int code, String reason, Map<String, String> headers, byte[] body) throws IOException {
        var response = new StringBuilder("HTTP/1.1 " + code + " " + reason + "\r\n");
        headers.forEach((name, value) -> response.append(name).append(": ").append(value).append("\r\n"));
        response.append("Content-Length: ").append(body.length).append("\r\n\r\n");
        out.write(response.toString().getBytes(StandardCharsets.UTF_8));
        out.write(body);
        out.flush();
    }

    private static byte[] readChunked(InputStream in) throws IOException {
        var decoded = new ByteArrayOutputStream();
        while (true) {
            var sizeLine = readLine(in);
            if (sizeLine == null) {
                throw new IOException("Unexpected end of chunked body");
            }

            var size = Integer.parseInt(sizeLine.split(";")[0].trim(), 16);
            if (size == 0) {
                // trailers, up to the empty line
                String trailer;
                while ((trailer = readLine(in)) != null && !trailer.isEmpty()) {
                    // ignored
                }
                return decoded.toByteArray();
            }

            decoded.write(in.readNBytes(size));
            // CRLF closing the chunk
            readLine(in);
        }
    }

    private static String readLine(InputStream in) throws IOException {
        var buffer = new ByteArrayOutputStream();
        int read;
        while ((read = in.read()) != -1) {
            if (read == '\n') {
                return buffer.toString(StandardCharsets.UTF_8).stripTrailing();
            }
            buffer.write(read);
        }
        return buffer.size() == 0 ? null : buffer.toString(StandardCharsets.UTF_8);
    }

    @Override
    public void close() throws IOException {
        serverSocket.close();
        executor.shutdownNow();
    }
}
