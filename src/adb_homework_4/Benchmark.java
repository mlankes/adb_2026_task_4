package adb_homework_4;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/**
 * Runs the Homework 4 benchmark matrix and writes one CSV row per trial.
 */
public final class Benchmark {
	private static final String WORKER_ARGUMENT = "--worker";
	private static final String RESULT_PREFIX = "BENCHMARK_RESULT,";
	private static final List<String> SCENARIOS = List.of("task1_isolation", "task1_writer_sweep",
			"task2_timestamp", "task3_atomic", "task4_deadlock_detection");
	private static final String CSV_HEADER = "task,scenario,isolation,deadlock_policy,locking_strategy,"
			+ "retry_strategy,num_tasks,queries_per_task,tuple_count,repeat,seed,status,"
			+ "writer_elapsed_ms,run_elapsed_ms,reader_executions,completed_writers,"
			+ "deadlocks_detected,abort_requests,dirty_read_observations,"
			+ "non_repeatable_read_observations";

	private Benchmark() {
	}

	public static void main(String[] args) throws Exception {
		if (args.length > 0 && WORKER_ARGUMENT.equals(args[0])) {
			runWorker(args);
			return;
		}

		Options options = parseOptions(args);
		runSuite(options);
	}

	private static void runSuite(Options options) throws IOException, InterruptedException {
		Path output = options.output.toAbsolutePath();
		Path parent = output.getParent();
		if (parent != null) {
			Files.createDirectories(parent);
		}

		Set<Integer> queryCounts = new TreeSet<>(options.querySweep);
		queryCounts.add(options.queries);
		try (BufferedWriter csv = Files.newBufferedWriter(output)) {
			csv.write(CSV_HEADER);
			csv.newLine();

			for (String scenario : options.scenarios) {
				switch (scenario) {
				case "task1_isolation" -> {
					for (int isolation = LockingTable.READ_UN_COMMITED;
							isolation <= LockingTable.USE_TABLE_LOCKS; isolation++) {
						runTrials(csv, options, scenario, isolation,
								LockingTable.DeadlockPolicy.NONE, LockingTable.LockingStrategy.TYPICAL,
								LockingTable.RetryStrategy.FIXED_DELAY, options.tasks, options.queries);
					}
				}
				case "task1_writer_sweep" -> {
					boolean timedOut = false;
					for (int writerCount = 1; writerCount <= options.maxSweepTasks; writerCount++) {
						if (timedOut) {
							writeSkippedTrials(csv, options, scenario, LockingTable.REPEATABLE_READ,
									LockingTable.DeadlockPolicy.NONE, LockingTable.LockingStrategy.TYPICAL,
									LockingTable.RetryStrategy.FIXED_DELAY, writerCount, options.queries);
						} else {
							timedOut = runTrials(csv, options, scenario, LockingTable.REPEATABLE_READ,
									LockingTable.DeadlockPolicy.NONE, LockingTable.LockingStrategy.TYPICAL,
									LockingTable.RetryStrategy.FIXED_DELAY, writerCount, options.queries);
						}
					}
				}
				case "task2_timestamp" -> {
					for (int queryCount : queryCounts) {
						for (LockingTable.DeadlockPolicy policy : new LockingTable.DeadlockPolicy[] {
								LockingTable.DeadlockPolicy.WOUND_WAIT,
								LockingTable.DeadlockPolicy.YOUNGEST_WINS}) {
							runTrials(csv, options, scenario, LockingTable.REPEATABLE_READ,
									policy, LockingTable.LockingStrategy.TYPICAL,
									LockingTable.RetryStrategy.FIXED_DELAY, options.tasks, queryCount);
						}
					}
				}
				case "task3_atomic" -> {
					for (int queryCount : queryCounts) {
						for (LockingTable.RetryStrategy retry : LockingTable.RetryStrategy.values()) {
							runTrials(csv, options, scenario, LockingTable.REPEATABLE_READ,
									LockingTable.DeadlockPolicy.NONE,
									LockingTable.LockingStrategy.ATOMIC_LOCKING,
									retry, options.tasks, queryCount);
						}
					}
				}
				case "task4_deadlock_detection" -> {
					for (int queryCount : queryCounts) {
						for (LockingTable.RetryStrategy retry : LockingTable.RetryStrategy.values()) {
							runTrials(csv, options, scenario, LockingTable.REPEATABLE_READ,
									LockingTable.DeadlockPolicy.DETECT,
									LockingTable.LockingStrategy.TYPICAL,
									retry, options.tasks, queryCount);
						}
					}
				}
				default -> throw new IllegalStateException("Unknown selected scenario: " + scenario);
				}
			}
		}
		System.out.println("Benchmark CSV written to " + output);
	}

	private static boolean runTrials(BufferedWriter csv, Options options, String scenario,
			int isolation, LockingTable.DeadlockPolicy policy,
			LockingTable.LockingStrategy locking, LockingTable.RetryStrategy retry,
			int tasks, int queries) throws IOException, InterruptedException {
		boolean timedOut = false;
		for (int repeat = 1; repeat <= options.repeats; repeat++) {
			long seed = options.seed + repeat - 1;
			Trial trial = new Trial(scenario, isolation, policy, locking, retry,
					tasks, queries, options.tuples, seed);
			Result result = runIsolated(trial, options.timeoutSeconds);
			timedOut |= "TIMEOUT".equals(result.status());
			csv.write(toCsv(trial, repeat, result));
			csv.newLine();
			csv.flush();
			System.out.printf("%s: isolation=%s policy=%s locking=%s retry=%s "
							+ "tasks=%d queries=%d repeat=%d status=%s%n",
					scenario, LockingTable.LOCK_LEVEL_NAMES[isolation], policy, locking,
					retry, tasks, queries, repeat, result.status());
		}
		return timedOut;
	}

	private static void writeSkippedTrials(BufferedWriter csv, Options options, String scenario,
			int isolation, LockingTable.DeadlockPolicy policy,
			LockingTable.LockingStrategy locking, LockingTable.RetryStrategy retry,
			int tasks, int queries) throws IOException {
		for (int repeat = 1; repeat <= options.repeats; repeat++) {
			Trial trial = new Trial(scenario, isolation, policy, locking, retry,
					tasks, queries, options.tuples, options.seed + repeat - 1);
			csv.write(toCsv(trial, repeat, Result.status("SKIPPED")));
			csv.newLine();
			csv.flush();
			System.out.printf("%s: isolation=%s policy=%s locking=%s retry=%s "
							+ "tasks=%d queries=%d repeat=%d status=SKIPPED%n",
					scenario, LockingTable.LOCK_LEVEL_NAMES[isolation], policy, locking,
					retry, tasks, queries, repeat);
		}
	}

	private static Result runIsolated(Trial trial, int timeoutSeconds)
			throws IOException, InterruptedException {
		Path workerLog = Files.createTempFile("adb-homework4-benchmark-", ".log");
		try {
			List<String> command = new ArrayList<>();
			command.add(javaExecutable());
			command.add("-cp");
			command.add(System.getProperty("java.class.path"));
			command.add(Benchmark.class.getName());
			command.add(WORKER_ARGUMENT);
			command.add(Integer.toString(trial.isolation()));
			command.add(trial.policy().name());
			command.add(trial.locking().name());
			command.add(trial.retry().name());
			command.add(Integer.toString(trial.tasks()));
			command.add(Integer.toString(trial.queries()));
			command.add(Integer.toString(trial.tuples()));
			command.add(Long.toString(trial.seed()));

			Process process = new ProcessBuilder(command)
					.redirectErrorStream(true)
					.redirectOutput(workerLog.toFile())
					.start();
			if (!process.waitFor(timeoutSeconds, TimeUnit.SECONDS)) {
				process.destroyForcibly();
				process.waitFor();
				return Result.status("TIMEOUT");
			}
			if (process.exitValue() != 0) {
				return Result.status("FAILED_EXIT_" + process.exitValue());
			}
			return readWorkerResult(workerLog);
		} finally {
			Files.deleteIfExists(workerLog);
		}
	}

	private static String javaExecutable() {
		String executable = System.getProperty("os.name").toLowerCase().contains("win")
				? "java.exe" : "java";
		return Path.of(System.getProperty("java.home"), "bin", executable).toString();
	}

	private static Result readWorkerResult(Path workerLog) throws IOException {
		try (BufferedReader reader = Files.newBufferedReader(workerLog)) {
			String line;
			while ((line = reader.readLine()) != null) {
				if (line.startsWith(RESULT_PREFIX)) {
					String[] values = line.substring(RESULT_PREFIX.length()).split(",");
					if (values.length != 8) {
						throw new IOException("Malformed benchmark worker result: " + line);
					}
					return new Result("COMPLETED", values[0], values[1], values[2],
							values[3], values[4], values[5], values[6], values[7]);
				}
			}
		}
		throw new IOException("Benchmark worker exited without reporting results");
	}

	private static void runWorker(String[] args) {
		if (args.length != 9) {
			throw new IllegalArgumentException("Invalid benchmark worker arguments");
		}
		int isolation = Integer.parseInt(args[1]);
		LockingTable.DeadlockPolicy policy = LockingTable.DeadlockPolicy.valueOf(args[2]);
		LockingTable.LockingStrategy locking = LockingTable.LockingStrategy.valueOf(args[3]);
		LockingTable.RetryStrategy retry = LockingTable.RetryStrategy.valueOf(args[4]);
		int tasks = Integer.parseInt(args[5]);
		int queries = Integer.parseInt(args[6]);
		int tuples = Integer.parseInt(args[7]);
		long seed = Long.parseLong(args[8]);
		if (tasks <= 0 || queries <= 0 || tuples < queries) {
			throw new IllegalArgumentException("Tasks and queries must be positive, and tuples >= queries");
		}

		LockingTable.numTasks = tasks;
		LockingTable.numQueriesPerTask = queries;
		LockingTable table = new LockingTable(isolation, policy, locking, retry, tuples);
		table.rand = new Random(seed);

		long runStart = System.nanoTime();
		table.run();
		long runElapsedMillis = (System.nanoTime() - runStart) / 1_000_000;
		System.out.printf("%s%d,%d,%d,%d,%d,%d,%d,%d%n",
				RESULT_PREFIX, table.writerElapsedMillis(), runElapsedMillis,
				table.readerExecutions(), table.tasksFinished.get(),
				table.deadlocksDetected(), table.abortRequestCount(),
				table.dirtyReadObservations(), table.nonRepeatableReadObservations());
	}

	private static String toCsv(Trial trial, int repeat, Result result) {
		return String.join(",",
				taskName(trial.scenario()),
				trial.scenario(),
				LockingTable.LOCK_LEVEL_NAMES[trial.isolation()],
				trial.policy().name(),
				trial.locking().name(),
				trial.retry().name(),
				Integer.toString(trial.tasks()),
				Integer.toString(trial.queries()),
				Integer.toString(trial.tuples()),
				Integer.toString(repeat),
				Long.toString(trial.seed()),
				result.status(),
				result.writerElapsedMillis(),
				result.runElapsedMillis(),
				result.readerFullScans(),
				result.completedWriters(),
				result.deadlocksDetected(),
				result.abortRequests(),
				result.dirtyReadObservations(),
				result.nonRepeatableReadObservations());
	}

	private static String taskName(String scenario) {
		if (scenario.startsWith("task1_")) {
			return "Task1";
		}
		if (scenario.startsWith("task2_")) {
			return "Task2";
		}
		if (scenario.startsWith("task3_")) {
			return "Task3";
		}
		if (scenario.startsWith("task4_")) {
			return "Task4";
		}
		throw new IllegalArgumentException("Unknown benchmark scenario: " + scenario);
	}

	private static Options parseOptions(String[] args) {
		Options options = new Options();
		for (int i = 0; i < args.length; i++) {
			String option = args[i];
			if ("--help".equals(option)) {
				printUsage();
				System.exit(0);
			}
			if (i + 1 >= args.length) {
				throw new IllegalArgumentException("Missing value for " + option);
			}
			String value = args[++i];
			switch (option) {
			case "--output" -> options.output = Path.of(value);
			case "--tuples" -> options.tuples = Integer.parseInt(value);
			case "--tasks" -> options.tasks = Integer.parseInt(value);
			case "--queries" -> options.queries = Integer.parseInt(value);
			case "--repeats" -> options.repeats = Integer.parseInt(value);
			case "--max-sweep-tasks" -> options.maxSweepTasks = Integer.parseInt(value);
			case "--timeout-seconds" -> options.timeoutSeconds = Integer.parseInt(value);
			case "--seed" -> options.seed = Long.parseLong(value);
			case "--query-sweep" -> options.querySweep = parseQuerySweep(value);
			case "--scenarios" -> options.scenarios = parseScenarios(value);
			default -> throw new IllegalArgumentException("Unknown option: " + option);
			}
		}
		if (options.maxSweepTasks == 0) {
			options.maxSweepTasks = options.tasks;
		}
		if (options.querySweep == null) {
			options.querySweep = List.of(10, 50, 100);
		}
		if (options.scenarios.isEmpty()) {
			throw new IllegalArgumentException("At least one scenario must be selected");
		}
		if (options.tasks <= 0 || options.queries <= 0 || options.tuples < options.queries
				|| options.repeats <= 0 || options.maxSweepTasks <= 0
				|| options.timeoutSeconds <= 0) {
			throw new IllegalArgumentException("All counts and timeout must be positive; tuples >= queries");
		}
		for (int queryCount : options.querySweep) {
			if (queryCount <= 0 || queryCount > options.tuples) {
				throw new IllegalArgumentException("Query sweep values must be positive and <= tuples");
			}
		}
		return options;
	}

	private static List<Integer> parseQuerySweep(String value) {
		List<Integer> counts = new ArrayList<>();
		for (String item : value.split(",")) {
			counts.add(Integer.parseInt(item.trim()));
		}
		return counts;
	}

	private static List<String> parseScenarios(String value) {
		List<String> selected = new ArrayList<>();
		for (String item : value.split(",")) {
			String scenario = item.trim();
			if (!SCENARIOS.contains(scenario)) {
				throw new IllegalArgumentException("Unknown scenario: " + scenario
						+ ". Available scenarios: " + String.join(",", SCENARIOS));
			}
			if (!selected.contains(scenario)) {
				selected.add(scenario);
			}
		}
		return selected;
	}

	private static void printUsage() {
		System.out.println("Usage: java adb_homework_4.Benchmark [options]");
		System.out.println("  --output PATH              CSV output (default: benchmark-results.csv)");
		System.out.println("  --tuples N                 Table rows per trial (default: 50000)");
		System.out.println("  --tasks N                  Writer tasks for main comparisons (default: 10)");
		System.out.println("  --queries N                Queries per writer (default: 100)");
		System.out.println("  --query-sweep N,N,...      Task 2-4 query counts (default: 10,50,100)");
		System.out.println("  --scenarios N,N,...        Scenarios to run (default: all)");
		System.out.println("  --max-sweep-tasks N        Task 1 repeatable-read writer sweep (default: --tasks)");
		System.out.println("  --repeats N                Trials per configuration (default: 3)");
		System.out.println("  --timeout-seconds N        Per-trial safety timeout (default: 120)");
		System.out.println("  --seed N                   Base random seed (default: 123456)");
	}

	private record Trial(String scenario, int isolation, LockingTable.DeadlockPolicy policy,
			LockingTable.LockingStrategy locking, LockingTable.RetryStrategy retry,
			int tasks, int queries, int tuples, long seed) {
	}

	private record Result(String status, String writerElapsedMillis, String runElapsedMillis,
			String readerFullScans, String completedWriters, String deadlocksDetected,
			String abortRequests, String dirtyReadObservations,
			String nonRepeatableReadObservations) {
		static Result status(String status) {
			return new Result(status, "", "", "", "", "", "", "", "");
		}
	}

	private static final class Options {
		private Path output = Path.of("benchmark-results.csv");
		private int tuples = 50_000;
		private int tasks = 10;
		private int queries = 100;
		private int repeats = 3;
		private int maxSweepTasks;
		private int timeoutSeconds = 120;
		private long seed = 123456;
		private List<Integer> querySweep;
		private List<String> scenarios = SCENARIOS;
	}
}
