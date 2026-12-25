/*
 * Copyright 2024-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.alibaba.cloud.ai.graph.agent.a2a;

import com.alibaba.cloud.ai.graph.OverAllState;
import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.alibaba.cloud.ai.graph.streaming.StreamingOutput;

import com.sun.net.httpserver.HttpServer;

import io.a2a.spec.AgentCapabilities;
import io.a2a.spec.AgentCard;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests that a failure of the remote A2A server is reported as a failure on the
 * streaming path as well, and not as a successful stream that carries no content.
 */
class A2aStreamingErrorPropagationTest {

	private HttpServer server;

	private String baseUrl;

	@BeforeEach
	void startServer() throws IOException {
		server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
		server.start();
		baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
	}

	@AfterEach
	void stopServer() {
		server.stop(0);
	}

	@Test
	@DisplayName("A failing status code must not be reported as a successful stream")
	void aFailingStatusCodeMustNotBeReportedAsASuccessfulStream() throws Exception {
		server.createContext("/", exchange -> {
			byte[] body = "boom".getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(500, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = streamingAction();
		var state = new OverAllState(Map.of("input", "hello"));

		var result = action.apply(state, config());
		var flux = (reactor.core.publisher.Flux<?>) result.get("messages");

		var thrown = assertThrows(RuntimeException.class, () -> flux.toIterable().forEach(output -> {
		}));
		assertTrue(message(thrown).contains("500"), "the failure has to name the status code: " + message(thrown));
	}

	@Test
	@DisplayName("A broken connection must not be reported as a successful stream")
	void aBrokenConnectionMustNotBeReportedAsASuccessfulStream() throws Exception {
		server.createContext("/", exchange -> {
			exchange.close();
		});

		var action = streamingAction();
		var state = new OverAllState(Map.of("input", "hello"));

		var result = action.apply(state, config());
		var flux = (reactor.core.publisher.Flux<?>) result.get("messages");

		assertThrows(RuntimeException.class, () -> flux.toIterable().forEach(output -> {
		}));
	}

	@Test
	@DisplayName("A remote failure status must not be reported as an empty success")
	void aRemoteFailureStatusMustNotBeReportedAsAnEmptySuccess() throws Exception {
		server.createContext("/", exchange -> {
			String payload = "{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"kind\":\"status-update\","
					+ "\"status\":{\"state\":\"failed\",\"message\":{\"parts\":[{\"kind\":\"text\","
					+ "\"text\":\"the remote agent failed\"}]}}}}";
			byte[] body = payload.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = nonStreamingAction();
		var state = new OverAllState(Map.of("input", "hello"));

		var thrown = assertThrows(RuntimeException.class, () -> action.apply(state, config()));
		assertTrue(message(thrown).contains("failed"),
				"the failure has to name the remote state: " + message(thrown));
	}

	@Test
	@DisplayName("The streaming path and the non streaming path have to agree on a failing status code")
	void theStreamingPathAndTheNonStreamingPathHaveToAgreeOnAFailingStatusCode() throws Exception {
		server.createContext("/", exchange -> {
			byte[] body = "boom".getBytes(StandardCharsets.UTF_8);
			exchange.sendResponseHeaders(500, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var state = new OverAllState(Map.of("input", "hello"));

		var streamingResult = streamingAction().apply(state, config());
		var flux = (reactor.core.publisher.Flux<?>) streamingResult.get("messages");
		var streaming = assertThrows(RuntimeException.class, () -> flux.toIterable().forEach(output -> {
		}));
		var nonStreaming = assertThrows(RuntimeException.class, () -> nonStreamingAction().apply(state, config()));

		assertTrue(message(streaming).contains("500"), message(streaming));
		assertTrue(message(nonStreaming).contains("500"), message(nonStreaming));
	}

	@Test
	@DisplayName("A stream that fails after some content has to report the failure and keep the content")
	void aStreamThatFailsAfterSomeContentHasToReportTheFailureAndKeepTheContent() throws Exception {
		server.createContext("/", exchange -> {
			String payload = "data: {\"result\":{\"kind\":\"artifact-update\",\"artifact\":{\"parts\":"
					+ "[{\"kind\":\"text\",\"text\":\"partial answer\"}]}}}\n\n"
					+ "data: {\"result\":{\"kind\":\"status-update\",\"status\":{\"state\":\"failed\"}}}\n\n";
			byte[] body = payload.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = streamingAction();
		var state = new OverAllState(Map.of("input", "hello"));
		var result = action.apply(state, config());
		var flux = (reactor.core.publisher.Flux<?>) result.get("messages");

		var thrown = assertThrows(RuntimeException.class, () -> flux.toIterable().forEach(output -> {
		}));
		assertTrue(thrown instanceof A2aRemoteCallException,
				"the failure has to be an A2aRemoteCallException, was " + thrown.getClass());

		var remoteFailure = (A2aRemoteCallException) thrown;
		assertTrue(remoteFailure.hasPartialResult(), "the content that did arrive must not be lost");
		assertTrue(remoteFailure.partialResult().contains("partial answer"), remoteFailure.partialResult());
	}

	@Test
	@DisplayName("The reason of the remote failure has to be reported")
	void theReasonOfTheRemoteFailureHasToBeReported() throws Exception {
		server.createContext("/", exchange -> {
			String payload = "{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"kind\":\"status-update\","
					+ "\"status\":{\"state\":\"failed\",\"message\":{\"parts\":[{\"kind\":\"text\","
					+ "\"text\":\"the upstream model refused\"}]}}}}";
			byte[] body = payload.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = nonStreamingAction();
		var state = new OverAllState(Map.of("input", "hello"));

		var thrown = assertThrows(RuntimeException.class, () -> action.apply(state, config()));
		assertTrue(message(thrown).contains("the upstream model refused"), message(thrown));
	}

	@Test
	@DisplayName("A canceled remote task must not be reported as an empty success")
	void aCanceledRemoteTaskMustNotBeReportedAsAnEmptySuccess() throws Exception {
		server.createContext("/", exchange -> {
			String payload = "{\"jsonrpc\":\"2.0\",\"id\":\"1\",\"result\":{\"kind\":\"status-update\","
					+ "\"status\":{\"state\":\"canceled\"}}}";
			byte[] body = payload.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "application/json");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = nonStreamingAction();
		var state = new OverAllState(Map.of("input", "hello"));

		var thrown = assertThrows(RuntimeException.class, () -> action.apply(state, config()));
		assertTrue(message(thrown).contains("canceled"), message(thrown));
	}

	@Test
	@DisplayName("A successful stream must not carry an error")
	void aSuccessfulStreamMustNotCarryAnError() throws Exception {
		var outputs = new CopyOnWriteArrayList<Object>();
		server.createContext("/", exchange -> {
			String payload = "data: {\"result\":{\"kind\":\"artifact-update\",\"artifact\":{\"parts\":"
					+ "[{\"kind\":\"text\",\"text\":\"hello\"}]}}}\n\n";
			byte[] body = payload.getBytes(StandardCharsets.UTF_8);
			exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
			exchange.sendResponseHeaders(200, body.length);
			try (OutputStream out = exchange.getResponseBody()) {
				out.write(body);
			}
		});

		var action = streamingAction();
		var state = new OverAllState(Map.of("input", "hello"));
		var result = action.apply(state, config());

		var flux = (reactor.core.publisher.Flux<?>) result.get("messages");
		flux.toIterable().forEach(outputs::add);

		assertFalse(outputs.isEmpty(), "the successful stream has to carry an output");
		for (var output : outputs) {
			if (output instanceof StreamingOutput<?> streamingOutput) {
				assertFalse(String.valueOf(streamingOutput.chunk()).startsWith("Error:"),
						"the successful stream must not carry an error: " + streamingOutput.chunk());
			}
		}
	}

	private A2aNodeActionWithConfig streamingAction() {
		return new A2aNodeActionWithConfig(agentCard(), "test-agent", true, "messages", "input", true);
	}

	private A2aNodeActionWithConfig nonStreamingAction() {
		return new A2aNodeActionWithConfig(agentCard(), "test-agent", true, "messages", "input", false);
	}

	private AgentCardWrapper agentCard() {
		AgentCard agentCard = mock(AgentCard.class);
		when(agentCard.name()).thenReturn("test-agent");
		when(agentCard.url()).thenReturn(baseUrl);
		AgentCapabilities capabilities = mock(AgentCapabilities.class);
		when(capabilities.streaming()).thenReturn(true);
		when(agentCard.capabilities()).thenReturn(capabilities);
		return new AgentCardWrapper(agentCard);
	}

	private RunnableConfig config() {
		return RunnableConfig.builder().threadId("thread-1").build();
	}

	private static String message(Throwable throwable) {
		var current = throwable;
		while (current.getMessage() == null && current.getCause() != null) {
			current = current.getCause();
		}
		return String.valueOf(current.getMessage());
	}

}
