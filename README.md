# JSON-RPC Client

[![License](https://img.shields.io/github/license/osslabz/json-rpc-client)](LICENSE)
[![Build](https://img.shields.io/github/actions/workflow/status/osslabz/json-rpc-client/build-on-push.yml?branch=dev&label=build&logo=git)](https://github.com/osslabz/json-rpc-client/actions/workflows/build-on-push.yml)
[![Release](https://img.shields.io/github/actions/workflow/status/osslabz/json-rpc-client/release.yml?branch=dev&label=release&logo=semanticrelease)](https://github.com/osslabz/json-rpc-client/actions/workflows/release.yml)
[![Reproducible Builds](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/jvm-repo-rebuild/reproducible-central/master/content/net/osslabz/json-rpc-client/badge.json)](https://github.com/jvm-repo-rebuild/reproducible-central/blob/master/content/net/osslabz/json-rpc-client/README.md)
[![Maven Central](https://img.shields.io/maven-central/v/net.osslabz/json-rpc-client?label=Maven%20Central)](https://central.sonatype.com/artifact/net.osslabz/json-rpc-client)

JSON-RPC client over TCP with reconnects and call timeouts. Requests and responses are newline-delimited JSON. The
client resends pending requests after a dropped connection. The API is 0.x and can still change.

## Installation

Requires Java 21 or later.

```xml
<dependency>
    <groupId>net.osslabz</groupId>
    <artifactId>json-rpc-client</artifactId>
    <version>0.0.8</version>
</dependency>
```

### Snapshots

Every push to `dev` publishes the next version as a `-SNAPSHOT` to Central's snapshot repository. Maven doesn't
search that repository by default, so a build that wants a snapshot declares it:

```xml
<repositories>
    <repository>
        <id>central-snapshots</id>
        <url>https://central.sonatype.com/repository/maven-snapshots/</url>
        <releases>
            <enabled>false</enabled>
        </releases>
        <snapshots>
            <enabled>true</enabled>
        </snapshots>
    </repository>
</repositories>
```

## Usage

```java
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;
import net.osslabz.jsonrpc.JsonRpcTcpClient;

try (JsonRpcTcpClient client = new JsonRpcTcpClient("localhost", 50001)) {
    JsonNode result = client.call("server.version", List.of("my-client", "1.4"));
}
```

`call` blocks until the response arrives or the call timeout (30 seconds by default) passes, then throws
`JsonRpcException`. Pass a `Duration` as the third constructor argument to change it. `callAsync` returns a
`CompletableFuture<JsonNode>` instead.

## License

Apache License 2.0, see [LICENSE](LICENSE).
