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
package com.alibaba.cloud.ai.graph.serializer.plain_text.jackson;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;


/**
 * The behaviour of the plain text Jackson serializer when the state carries the
 * marker keys {@code @type}, {@code @class} and {@code @typeHint}.
 * <p>
 * These keys are the markers of the serializer itself. A state that carries a map
 * with such a key collides with them. The serializer refuses such a state instead of
 * dropping the key without a word or reading it as a type.
 * </p>
 */
class JacksonStateSerializerMarkerCollisionTest {

	private final JacksonStateSerializer serializer = new JacksonStateSerializer(
			com.alibaba.cloud.ai.graph.OverAllState::new, new ObjectMapper()) {
	};

	@Test
	@DisplayName("A nested map with a marker key is refused when the state is written")
	void aNestedMapWithAMarkerKeyIsRefusedWhenTheStateIsWritten() throws Exception {
		Map<String, Object> product = new LinkedHashMap<>();
		product.put("@type", "Product");
		product.put("name", "a product");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", product);

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertEquals("@type", thrown.getKey());
		Assertions.assertEquals("state.payload.@type", thrown.getPath());
		Assertions.assertTrue(thrown.getMessage().contains("@type"), thrown.getMessage());
		Assertions.assertTrue(thrown.getMessage().contains("state.payload"), thrown.getMessage());
	}

	@Test
	@DisplayName("A map with a @class marker key is refused when the state is written")
	void aMapWithAClassMarkerKeyIsRefusedWhenTheStateIsWritten() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@class", "com.example.NotOnTheClasspath");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertEquals("@class", thrown.getKey());
		Assertions.assertEquals("state.payload.@class", thrown.getPath());
	}

	@Test
	@DisplayName("A map with a @typeHint marker key is refused when the state is written")
	void aMapWithATypeHintMarkerKeyIsRefusedWhenTheStateIsWritten() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@typeHint", "java.util.HashMap");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertEquals("@typeHint", thrown.getKey());
		Assertions.assertEquals("state.payload.@typeHint", thrown.getPath());
	}

	@Test
	@DisplayName("A top level map with a marker key is refused when the state is written")
	void aTopLevelMapWithAMarkerKeyIsRefusedWhenTheStateIsWritten() throws Exception {
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("@type", "Product");
		data.put("name", "a product");

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertEquals("@type", thrown.getKey());
		Assertions.assertEquals("state.@type", thrown.getPath());
	}

	@Test
	@DisplayName("A marker key inside a list is refused when the state is written")
	void aMarkerKeyInsideAListIsRefusedWhenTheStateIsWritten() throws Exception {
		Map<String, Object> product = new LinkedHashMap<>();
		product.put("@type", "Product");
		product.put("name", "a product");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", List.of(product));

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertEquals("@type", thrown.getKey());
		Assertions.assertEquals("state.payload[0].@type", thrown.getPath());
	}

	@Test
	@DisplayName("The message of the refusal names the key and does not carry the value")
	void theMessageOfTheRefusalNamesTheKeyAndDoesNotCarryTheValue() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@type", "a secret value that must not be logged");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		var thrown = Assertions.assertThrows(ReservedMarkerKeyException.class, () -> write(data));
		Assertions.assertFalse(thrown.getMessage().contains("a secret value"), thrown.getMessage());
		Assertions.assertTrue(thrown.getMessage().contains("reserved"), thrown.getMessage());
	}

	@Test
	@DisplayName("A state without a marker key is written and read back unchanged")
	void aStateWithoutAMarkerKeyIsWrittenAndReadBackUnchanged() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("name", "a product");
		payload.put("kind", "book");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);
		data.put("count", 3);

		var read = roundTrip(data);
		Assertions.assertEquals("a product", ((Map<?, ?>) read.get("payload")).get("name"));
		Assertions.assertEquals("book", ((Map<?, ?>) read.get("payload")).get("kind"));
		Assertions.assertEquals(3, read.get("count"));
	}

	@Test
	@DisplayName("The markers the framework writes itself are not affected")
	void theMarkersTheFrameworkWritesItselfAreNotAffected() throws Exception {
		// The framework writes "@type" itself when it turns a GraphResponse into a
		// snapshot. The check runs before that conversion, so it never sees those.
		var response = com.alibaba.cloud.ai.graph.GraphResponse.of("a result");
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("graphResponse", response);

		var read = roundTrip(data);
		Assertions.assertNotNull(read.get("graphResponse"));
	}

	private void write(Map<String, Object> data) throws Exception {
		var bytes = new ByteArrayOutputStream();
		try (var out = new ObjectOutputStream(bytes)) {
			serializer.writeData(data, out);
		}
	}

	private Map<String, Object> roundTrip(Map<String, Object> data) throws Exception {
		var bytes = new ByteArrayOutputStream();
		try (var out = new ObjectOutputStream(bytes)) {
			serializer.writeData(data, out);
		}
		try (var in = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
			return serializer.readData(in);
		}
	}

}
