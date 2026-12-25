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
package com.alibaba.cloud.ai.graph.checkpoint.savers.file;

import com.alibaba.cloud.ai.graph.CompileConfig;
import com.alibaba.cloud.ai.graph.RunnableConfig;
import com.alibaba.cloud.ai.graph.StateGraph;
import com.alibaba.cloud.ai.graph.checkpoint.config.SaverConfig;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static com.alibaba.cloud.ai.graph.StateGraph.END;
import static com.alibaba.cloud.ai.graph.StateGraph.START;
import static com.alibaba.cloud.ai.graph.action.AsyncNodeAction.node_async;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for the file names of the legacy checkpoint files of {@link FileSystemSaver}.
 * <p>
 * The live file of a thread and the backup files of a release have to live in
 * separate name spaces, so that a thread can never read the backup of another
 * thread.
 */
class FileSystemSaverBackupNameTest {

	@Test
	void theBackupOfAThreadIsNotTheLiveFileOfAnotherThread(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		var released = RunnableConfig.builder().threadId("x").build();
		var other = RunnableConfig.builder().threadId("x-v1").build();

		compiled.invoke(java.util.Map.of(), released);
		var releasedCount = saver.list(released).size();
		assertTrue(releasedCount > 0, "the released thread has checkpoints");
		saver.release(released);

		// The backup of the released thread must not be the live file of the other
		// thread. Under the previous naming it was, so the other thread read the
		// released checkpoints.
		assertTrue(saver.list(other).isEmpty(),
				"the other thread must not see the released checkpoints, found " + saver.list(other).size());
	}

	@Test
	void theBackupCarriesTheVersionAfterTheExtension(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		var released = RunnableConfig.builder().threadId("x").build();
		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);

		var names = fileNames(root);
		assertTrue(names.contains("thread-x.saver.v1"), "expected the versioned backup name, found " + names);
		assertFalse(names.contains("thread-x-v1.saver"), "the previous backup name must not be written any more");
	}

	@Test
	void everyReleaseOfAThreadHasItsOwnBackup(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		var released = RunnableConfig.builder().threadId("x").build();
		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);
		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);

		var names = fileNames(root);
		assertTrue(names.contains("thread-x.saver.v1"), "expected the first backup, found " + names);
		assertTrue(names.contains("thread-x.saver.v2"), "expected the second backup, found " + names);
	}

	@Test
	void theVersionScanContinuesAfterABackupOfThePreviousNaming(@TempDir Path root) throws Exception {
		// A backup of the previous naming is already there. The next release has to
		// continue after it, so that the backup is not overwritten.
		Files.writeString(root.resolve("thread-x-v3.saver"), "old");

		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		var released = RunnableConfig.builder().threadId("x").build();
		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);

		var names = fileNames(root);
		assertTrue(names.contains("thread-x.saver.v4"), "the next version has to continue after v3, found " + names);
		assertTrue(Files.exists(root.resolve("thread-x-v3.saver")), "the old backup must not be deleted");
	}

	@Test
	void theDefaultThreadIdIsReserved(@TempDir Path root) {
		var saver = saver(root);
		// "$default" is the id of the thread that runs without an explicit thread id,
		// so it must not be usable as an explicit one.
		var explicitDefault = RunnableConfig.builder().threadId("$default").build();

		assertThrows(IllegalArgumentException.class, () -> saver.list(explicitDefault));
		assertThrows(IllegalArgumentException.class, () -> saver.get(explicitDefault));
		assertThrows(IllegalArgumentException.class, () -> saver.deleteFile(explicitDefault));
	}

	@Test
	void aThreadWithoutAnExplicitIdUsesTheFileOfTheDefaultThread(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		var implicit = RunnableConfig.builder().build();
		compiled.invoke(java.util.Map.of(), implicit);

		// The file of the default thread is named after the reserved id.
		assertTrue(Files.exists(root.resolve("thread-$default.saver")), "found " + fileNames(root));
	}

	@Test
	void aLiveFileAndABackupNeverHaveTheSameName(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		// A thread id that would produce the name of a backup of another thread
		// under the previous naming.
		var released = RunnableConfig.builder().threadId("x").build();
		var other = RunnableConfig.builder().threadId("x.saver.v1").build();

		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);
		compiled.invoke(java.util.Map.of(), other);

		var names = fileNames(root);
		var live = names.stream().filter(name -> name.endsWith(".saver")).toList();
		var backups = names.stream().filter(name -> !name.endsWith(".saver")).toList();

		// A live file always ends with the extension, a backup always ends with the
		// version, so the two name spaces cannot overlap.
		assertTrue(live.contains("thread-x.saver.v1.saver"), "found " + names);
		assertTrue(backups.contains("thread-x.saver.v1"), "found " + names);
		for (var backup : backups) {
			assertFalse(live.contains(backup), "the backup " + backup + " collides with a live file " + live);
		}
	}

	@Test
	void theLiveFileOfAThreadAndTheBackupOfAnotherThreadNeverCollide(@TempDir Path root) throws Exception {
		var saver = saver(root);
		var compiled = oneStepGraph().compile(compileConfig(saver));

		// The ids of these two threads produce the name of a backup and of a live
		// file under the previous naming.
		var released = RunnableConfig.builder().threadId("x").build();
		var other = RunnableConfig.builder().threadId("x-v1").build();

		compiled.invoke(java.util.Map.of(), released);
		saver.release(released);
		compiled.invoke(java.util.Map.of(), other);

		var names = fileNames(root);
		assertTrue(names.contains("thread-x.saver.v1"), "found " + names);
		assertTrue(names.contains("thread-x-v1.saver"), "found " + names);
		assertTrue(saver.list(other).size() > 0, "the other thread has its own checkpoints");
	}

	private static FileSystemSaver saver(Path root) {
		return FileSystemSaver.builder()
			.managedCheckpoints(false)
			.targetFolder(root)
			.stateSerializer(StateGraph.DEFAULT_JACKSON_SERIALIZER)
			.build();
	}

	private static List<String> fileNames(Path root) throws Exception {
		try (Stream<Path> files = Files.list(root)) {
			return files.map(path -> path.getFileName().toString()).sorted().toList();
		}
	}

	private static CompileConfig compileConfig(FileSystemSaver saver) {
		return CompileConfig.builder().saverConfig(SaverConfig.builder().register(saver).build()).build();
	}

	private static StateGraph oneStepGraph() throws Exception {
		return new StateGraph()
			.addNode("step", node_async(state -> java.util.Map.of()))
			.addEdge(START, "step")
			.addEdge("step", END);
	}

}
