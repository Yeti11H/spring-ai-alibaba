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

import java.io.IOException;

/**
 * Signals that the state carries a map with a key that the serializer reserves for
 * its own type markers.
 * <p>
 * The plain text Jackson serializer marks the type of a node with the keys
 * {@code @type}, {@code @class} and {@code @typeHint}. The state of a graph is a plain
 * map, so a map that carries such a key collides with those markers: on the way back
 * the key is either dropped without a word, or it is read as a type and the read
 * fails. Neither outcome is acceptable for data the user put in the state, so the
 * serializer refuses it and names the key that has to be renamed.
 * </p>
 */
public class ReservedMarkerKeyException extends IOException {

	private static final long serialVersionUID = 1L;

	private final String key;

	private final String path;

	/**
	 * @param key the reserved key that was found, never {@code null}
	 * @param path where the key was found, in the form {@code state.payload[0]}, never
	 * {@code null}
	 */
	public ReservedMarkerKeyException(String key, String path) {
		super("The state carries the key '" + key + "' at '" + path
				+ "', but that key is reserved by the serializer for its type markers."
				+ " Rename the key, for example to '" + suggestedName(key) + "'.");
		this.key = key;
		this.path = path;
	}

	/**
	 * The reserved key that was found.
	 * @return the key, never {@code null}
	 */
	public String getKey() {
		return this.key;
	}

	/**
	 * Where the key was found.
	 * @return the path, never {@code null}
	 */
	public String getPath() {
		return this.path;
	}

	/**
	 * A name the user can rename the key to without losing its meaning.
	 * @param key the reserved key
	 * @return the suggested name, never {@code null}
	 */
	private static String suggestedName(String key) {
		return key.substring(1);
	}

}
