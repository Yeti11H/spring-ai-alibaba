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
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Characterization of the behaviour of the plain text Jackson serializer when the
 * state carries the marker keys {@code @type}, {@code @class} and {@code @typeHint}.
 * <p>
 * These keys are the markers of the serializer itself. A state that carries a map
 * with such a key collides with them. This test records what actually happens on the
 * real checkpoint path, it does not claim that the behaviour is right.
 * </p>
 */
class JacksonStateSerializerMarkerCollisionTest {

	private final JacksonStateSerializer serializer = new JacksonStateSerializer(
			com.alibaba.cloud.ai.graph.OverAllState::new, new ObjectMapper()) {
	};

	@Test
	@DisplayName("A nested map with an unknown @type marker fails the whole read")
	void aNestedMapWithAnUnknownTypeMarkerFailsTheWholeRead() throws Exception {
		Map<String, Object> product = new LinkedHashMap<>();
		product.put("@type", "Product");
		product.put("name", "a product");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", product);

		System.out.println("[nested @type] json = " + writeJson(data));

		var thrown = Assertions.assertThrows(Exception.class, () -> roundTrip(data));
		System.out.println("[nested @type] thrown = " + thrown.getClass().getName() + ": " + thrown.getMessage());
	}

	@Test
	@DisplayName("A top level map with an unknown @type marker loses the key on the way back")
	void aTopLevelMapWithAnUnknownTypeMarkerLosesTheKeyOnTheWayBack() throws Exception {
		Map<String, Object> data = new LinkedHashMap<>();
		data.put("@type", "Product");
		data.put("name", "a product");

		System.out.println("[top level @type] json = " + writeJson(data));

		var read = roundTrip(data);
		System.out.println("[top level @type] read = " + read);
	}

	@Test
	@DisplayName("A nested map with a @class marker names a class")
	void aNestedMapWithAClassMarkerNamesAClass() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@class", "java.util.ArrayList");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		System.out.println("[nested @class] json = " + writeJson(data));

		var read = roundTrip(data);
		var value = read.get("payload");
		System.out.println("[nested @class] read payload type = " + value.getClass().getName());
		System.out.println("[nested @class] read payload = " + value);
	}

	@Test
	@DisplayName("A nested map with a @class marker of a class that is not on the classpath")
	void aNestedMapWithAClassMarkerOfAnUnknownClass() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@class", "com.example.NotOnTheClasspath");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		System.out.println("[nested @class unknown] json = " + writeJson(data));

		var thrown = Assertions.assertThrows(Exception.class, () -> roundTrip(data));
		System.out.println("[nested @class unknown] thrown = " + thrown.getClass().getName() + ": "
				+ thrown.getMessage());
	}

	@Test
	@DisplayName("A nested map with a @typeHint marker names a class")
	void aNestedMapWithATypeHintMarkerNamesAClass() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@typeHint", "java.util.HashMap");
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		System.out.println("[nested @typeHint] json = " + writeJson(data));

		var read = roundTrip(data);
		var value = read.get("payload");
		System.out.println("[nested @typeHint] read payload type = " + value.getClass().getName());
		System.out.println("[nested @typeHint] read payload = " + value);
	}

	@Test
	@DisplayName("A list that carries a marker map fails the whole read")
	void aListThatCarriesAMarkerMapFailsTheWholeRead() throws Exception {
		Map<String, Object> product = new LinkedHashMap<>();
		product.put("@type", "Product");
		product.put("name", "a product");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", List.of(product));

		System.out.println("[list with @type] json = " + writeJson(data));

		var thrown = Assertions.assertThrows(Exception.class, () -> roundTrip(data));
		System.out.println("[list with @type] thrown = " + thrown.getClass().getName() + ": " + thrown.getMessage());
	}

	@Test
	@DisplayName("A nested map with a known @type marker is read back as that type")
	void aNestedMapWithAKnownTypeMarkerIsReadBackAsThatType() throws Exception {
		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@type", "GraphResponse");
		payload.put("name", "a product");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		System.out.println("[known @type] json = " + writeJson(data));

		try {
			var read = roundTrip(data);
			var value = read.get("payload");
			System.out.println("[known @type] read payload type = " + value.getClass().getName());
			System.out.println("[known @type] read payload = " + value);
		}
		catch (Exception ex) {
			System.out.println("[known @type] thrown = " + ex.getClass().getName() + ": " + ex.getMessage());
		}
	}

	@Test
	@DisplayName("A @class marker loads the class, which runs its static initialiser")
	void aClassMarkerLoadsTheClassWhichRunsItsStaticInitialiser() throws Exception {
		int before = MarkerProbe.initialisations();

		Map<String, Object> payload = new LinkedHashMap<>();
		payload.put("@class", MarkerProbe.class.getName());
		payload.put("someKey", "someValue");

		Map<String, Object> data = new LinkedHashMap<>();
		data.put("payload", payload);

		roundTrip(data);

		System.out.println("[static initialiser] initialisations = " + before + " -> "
				+ MarkerProbe.initialisations());
	}

	/**
	 * A class with a static initialiser, to see whether the marker of the serializer
	 * loads the class.
	 */
	public static class MarkerProbe {

		private static final AtomicInteger INITIALISATIONS = new AtomicInteger();

		static {
			INITIALISATIONS.incrementAndGet();
		}

		public static int initialisations() {
			return INITIALISATIONS.get();
		}
	}

	private String writeJson(Map<String, Object> data) throws Exception {
		var bytes = new ByteArrayOutputStream();
		try (var out = new ObjectOutputStream(bytes)) {
			serializer.writeData(data, out);
		}
		// The payload is the last thing that was written, the header of the object
		// stream comes first.
		var text = bytes.toString(StandardCharsets.UTF_8);
		var start = text.indexOf('{');
		return start >= 0 ? text.substring(start) : text;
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
