package adb_homework_4;

import java.util.Random;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 
 * @author Martin Schaeler martin.schaeler@kit.edu
 * 
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in
# all copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
# THE SOFTWARE.
*/

public class LockingTable {
	/** Number of Writer tasks updating the DB concurrently. */
	static int numTasks			= 10;
	/** Number of update statements per tasks. */
	static int numQueriesPerTask 	= 100;
	/**
	 * These are the transactions issuing only write locks.
	 */
	final Writer[] myWriter;
	static final int THOUSAND = 1000;
	/** Parameter scaling the write cost in update()*/
	static final long ADDITIONAL_WRITE_COST = 10;
	
	Random rand = new Random(123456);
	int numTuples = 5*THOUSAND*THOUSAND;
	/** maximum value of data_value attribute*/
	double maxValue = 50.0f;
	/**
	 * Counts the number of finished tasks. Needs to be atomic, since multiple tasks may write to it concurrently..
	 */
	AtomicInteger tasksFinished;
	private final AtomicInteger abortRequests = new AtomicInteger();
	private final AtomicLong firstWriterStartNanos = new AtomicLong();
	private volatile long writerElapsedMillis = -1;
	private volatile int readerExecutions;
	private volatile int dirtyReadObservations;
	private volatile int nonRepeatableReadObservations;
	public static final int NOT_MODIFIED = -1;
	
	/** Shall we start the reader task?*/
	boolean runReader = true;
	/** Shall we start the writer task?*/
	boolean runWriter = true;
	
	/******************* Begin Table and pseudo schema ********************/
	/**
	 * tableData[tid] gives me the tid'th tuple.
	 * Each tuple has three attributes. You can access them via:  table_data[tid][data_id] etc.
	 */
	private double[][] tableData;
	/**  Attribute offset of DATA_ID in tuple, i.e., use tuple[DATA_ID]	 */
	static final int DATA_ID 		= 0;
	/**  Attribute offset of DATA_VALUE in tuple, i.e., use tuple[DATA_VALUE]	 */
	static final int DATA_VALUE 	= 1;
	/**  Attribute offset of MODIFIED_BY in tuple, i.e., use tuple[MODIFIED_BY]	 */
	static final int MODIFIED_BY 	= 2;
	
	/******************* Begin SQL isolation levels ********************/
	
	/** Definition according to SQL standard: No Islation */
	static final int READ_UN_COMMITED	= 0;
	/** Definition according to SQL standard:  Nonrepeatable reads and phantom reads possible*/
	static final int READ_COMMITED	 	= READ_UN_COMMITED+1;
	/** Definition according to SQL standard phantom reads possible*/
	static final int REPEATABLE_READ	= READ_COMMITED+1;
	/** enforce serial execution: no anomaly possible */
	static final int USE_TABLE_LOCKS 	= REPEATABLE_READ+1;

	final int isolationLevel;
	final DeadlockPolicy deadlockPolicy;
	public enum DeadlockPolicy { NONE, WOUND_WAIT, YOUNGEST_WINS, DETECT }
	final LockingStrategy lockingStrategy;
	public  enum LockingStrategy { TYPICAL, ATOMIC_LOCKING }
	final RetryStrategy retryStrategy;
	public enum RetryStrategy { FIXED_DELAY, EXPONENTIAL_BACKOFF }
	private static final long DEFAULT_RETRY_DELAY_MILLIS = 10;
	private static final long DEFAULT_MAX_RETRY_DELAY_MILLIS = 1000;
	static final long DEADLOCK_DETECTION_TIMEOUT_MILLIS = 5000;
	private final long initialRetryDelayMillis;
	private final long maxRetryDelayMillis;
	static final String[] LOCK_LEVEL_NAMES = {"READ_UN_COMMITED", "READ_COMMITED", "REPEATABLE_READ", "SERIAL"};
	//static final long ADDTIONAL_QUERY_COST = 1;//For Thread.sleep()
	
	/******************* Begin locking stuff ********************/
	
	/** Read/Write lock for each tuple. Use functions getReadLock(), getWriteLock, releaseReadLock, releaseWriteLock */
	private final Semaphore rowLocks[];
	private final Transaction[] writeLockOwners;
	private final ArrayList<Transaction>[] readLockOwners;
	private final Object lockMonitor = new Object(); // Helper object for synchronizing access to locks and owners
	private record LockRequest(int row, boolean write) {}
	private final LinkedHashMap<Transaction, LockRequest> waiting = new LinkedHashMap<>();
	private int deadlocks;
	/** Table lock for serial execution. */
	private final Semaphore table_lock = new Semaphore(1, true);//only one Table can access, FIFO guarantee.
	long TIME_OUT = 5;//seconds
	
	public LockingTable(final int isolation_level){
		this(isolation_level, DeadlockPolicy.NONE);
	}

	public LockingTable(final int isolation_level, DeadlockPolicy deadlockPolicy){
		this(isolation_level, deadlockPolicy, LockingStrategy.TYPICAL, RetryStrategy.FIXED_DELAY);
	}

	public LockingTable(final int isolation_level, DeadlockPolicy deadlockPolicy,
			LockingStrategy lockingStrategy, RetryStrategy retryStrategy) {
		this(isolation_level, deadlockPolicy, lockingStrategy, retryStrategy, 50000);
	}

	@SuppressWarnings("unchecked")
	LockingTable(final int isolation_level, int tupleCount){
		this(isolation_level, DeadlockPolicy.NONE, tupleCount);
	}

	@SuppressWarnings("unchecked")
	LockingTable(final int isolation_level, DeadlockPolicy deadlockPolicy, int tupleCount) {
		this(isolation_level, deadlockPolicy, LockingStrategy.TYPICAL,
				RetryStrategy.FIXED_DELAY, tupleCount);
	}

	@SuppressWarnings("unchecked")
	LockingTable(final int isolation_level, DeadlockPolicy deadlockPolicy,
			LockingStrategy lockingStrategy, RetryStrategy retryStrategy, int tupleCount) {
		this(isolation_level, deadlockPolicy, lockingStrategy, retryStrategy, tupleCount,
				DEFAULT_RETRY_DELAY_MILLIS, DEFAULT_MAX_RETRY_DELAY_MILLIS);
	}

	@SuppressWarnings("unchecked")
	LockingTable(final int isolation_level, DeadlockPolicy deadlockPolicy,
			LockingStrategy lockingStrategy, RetryStrategy retryStrategy, int tupleCount,
			long initialRetryDelayMillis, long maxRetryDelayMillis) {
		if (isolation_level < READ_UN_COMMITED || isolation_level >= LOCK_LEVEL_NAMES.length) {
			throw new IllegalArgumentException("Unknown isolation level: " + isolation_level);
		}
		if (deadlockPolicy == null) {
			throw new IllegalArgumentException("Deadlock policy is required");
		}
		if (lockingStrategy == null || retryStrategy == null) {
			throw new IllegalArgumentException("Locking and retry strategies are required");
		}
		if (deadlockPolicy == DeadlockPolicy.DETECT && lockingStrategy != LockingStrategy.TYPICAL) {
			throw new IllegalArgumentException("Deadlock detection requires TYPICAL locking");
		}
		if (tupleCount <= 0) {
			throw new IllegalArgumentException("Tuple count must be positive");
		}
		if (initialRetryDelayMillis <= 0 || maxRetryDelayMillis < initialRetryDelayMillis) {
			throw new IllegalArgumentException("Retry delays must be positive and max delay must be at least the initial delay");
		}
		numTuples = tupleCount;
		this.isolationLevel = isolation_level;
		this.deadlockPolicy = deadlockPolicy;
		this.lockingStrategy = lockingStrategy;
		this.retryStrategy = retryStrategy;
		this.initialRetryDelayMillis = initialRetryDelayMillis;
		this.maxRetryDelayMillis = maxRetryDelayMillis;
		this.tasksFinished = new AtomicInteger(0);
		this.myWriter = new Writer[numTasks];

		this.tableData = new double[numTuples][3];    //three attributes
		this.rowLocks = new Semaphore[numTuples];    //one for each tuple
		this.writeLockOwners = new Transaction[numTuples];
		this.readLockOwners = (ArrayList<Transaction>[]) new ArrayList<?>[numTuples];

		System.out.println("Creating DB with " + numTuples + " rows");
		//insert data and prepare locks
		for (int i = 0; i < numTuples; i++) {
			this.tableData[i][DATA_ID] = i;                            //set key
			this.tableData[i][DATA_VALUE] = rand.nextDouble() * maxValue;    //some value
			this.tableData[i][MODIFIED_BY] = NOT_MODIFIED;                    //no one modified me

			//also create locking stuff
			this.rowLocks[i] = new Semaphore(numTasks, true);//they all can read concurrently requiring one permit. A write, however, requires *all* permits.
		}
	}

	void startWriters(ThreadPoolExecutor executor) {
		//create them
		for(int i=0;i<numTasks;i++) {
			myWriter[i] = new Writer(i, this); 
		}
	
		//start them
		for(Writer task : myWriter) {
			executor.execute((Runnable) task);
		}
		executor.shutdown();
	}
	
	/**
	 * Call this to start the experiment.
	 */
	public void run() {
		if (runReader == false) {
			System.out.println("Not running reader");
		}
		if (runWriter == false) {
			System.out.println("Not running writers");
		}
		//Execute tasks
		int threads = runReader && runWriter ? numTasks + 1 : numTasks;
		ThreadPoolExecutor executor =
				(ThreadPoolExecutor) Executors.newFixedThreadPool(threads);

		Reader reader = runReader ? new Reader(this) : null;
		if (reader != null) {
			executor.execute(reader);
		}

		if (runWriter) {
			startWriters(executor);
		}

		//wait for the tasks to finish
		while (!executor.isTerminated()) {
			try {
				Thread.sleep(100);
			} catch (InterruptedException e) {
				e.printStackTrace();
			}
		}
		if (reader != null) {
			readerExecutions = reader.numExecutions;
			dirtyReadObservations = reader.un_commited.size();
			nonRepeatableReadObservations = reader.non_repeatable.size();
		}
		if (deadlockPolicy == DeadlockPolicy.DETECT) {
			System.out.println("Writers finished " + tasksFinished.get() + "/" + numTasks);
			System.out.println("Deadlocks resolved " + deadlocks);
			if (reader != null) {
				System.out.println("Full Reader runs " + reader.numExecutions);
			}
		}
	}

	void writerTaskStarted() {
		firstWriterStartNanos.compareAndSet(0, System.nanoTime());
	}

	int writerTaskFinished() {
		int finished = tasksFinished.incrementAndGet();
		if (finished == numTasks) {
			long started = firstWriterStartNanos.get();
			if (started != 0) {
				writerElapsedMillis = (System.nanoTime() - started) / 1_000_000;
			}
		}
		return finished;
	}

	void abortRequested() {
		abortRequests.incrementAndGet();
	}

	int deadlocksDetected() {
		return deadlocks;
	}

	int abortRequestCount() {
		return abortRequests.get();
	}

	long writerElapsedMillis() {
		return writerElapsedMillis;
	}

	int readerExecutions() {
		return readerExecutions;
	}

	int dirtyReadObservations() {
		return dirtyReadObservations;
	}

	int nonRepeatableReadObservations() {
		return nonRepeatableReadObservations;
	}
	
	public static void main(String[] args){
		//Config the infrastructure
		int isolation_level;
		// isolation_level = USE_TABLE_LOCKS;
		isolation_level = REPEATABLE_READ;
		//isolation_level = READ_COMMITED;
		// isolation_level = READ_UN_COMMITED;
		DeadlockPolicy deadlock_policy = DeadlockPolicy.DETECT;
		LockingStrategy locking_strategy = LockingStrategy.TYPICAL;
		RetryStrategy retry_strategy = RetryStrategy.FIXED_DELAY;
		LockingTable.numTasks = 10;// On my machine 10 tasks is enough plenty of deadlocks for REPEATABLE_READ isolation level. XXX-set it before creating LockingTable
		
		//Create DB
		LockingTable b = new LockingTable(isolation_level, deadlock_policy, locking_strategy, retry_strategy);

		//Parameters relevant for experimentation
		//b.runReader = false;//set it to true if you want only writers to start.
		b.run();
	}

	/**
	 * Only for reading. Do not modify the tuple. 
	 * It will be visible in the table without any isolation level guarantees. 
	 * For writing to a tuple call update();
	 * @param tid
	 * @return
	 */
	public double[] getTuple(final int tid) {
		return this.tableData[tid];
	}

	/**
	 * Use this method to update a tuple. It sleeps after the actual write to emulate that writing usually is costly.
	 * @param tid
	 * @param task
	 * @param new_value
	 * @return before image of the modified tuple
	 */
	public double[] update(final int tid, final int task, final double new_value) {
		double[] tuple = this.tableData[tid];
		double[] beforeImage = new double[tuple.length]; 
		System.arraycopy(tuple, 0, beforeImage, 0, tuple.length);//copy tuple into beforeImage
		tuple[MODIFIED_BY] = task;
		tuple[DATA_VALUE]  = new_value;
		try {
			Thread.sleep(ADDITIONAL_WRITE_COST);
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
		return beforeImage;
	}
	
	/**
	 * Call this in rollback to restore the old values of a tuple. 
	 * Note, we assume that you hold a write lock on this tuple, or no locking is required. 
	 * @param beforeImage
	 * @param tid
	 */
	public void restoreOldTupleValues(double[] beforeImage, int tid) {
		double[] tuple = this.tableData[tid];
		System.arraycopy(beforeImage, 0, tuple, 0, tuple.length);//copy beforeImage into tuple
	}
	
	/**
	 * Exclusively lock the table. Do not forget to release this lock. There is no check for row locks. So, do not mix the isolation levels.
	 */
	public void getTableLock() {
		this.table_lock.acquireUninterruptibly();
	}
	
	public void releaseTableLock() {
		this.table_lock.release();
	}
	
	/**
	 * Get a non exclusive lock on this tuple. It uses one permit of the Semaphore.
	 * @param tid
	 */
	public void getReadLock(final int tid, Transaction t){
		acquireRow(tid, t, false);
	}
	
	/**
	 * Get an exclusive lock, by using all permits.
	 * @param tid
	 */
	public void getWriteLock(final int tid,  Transaction t){
		acquireRow(tid, t, true);
	}

	private void acquireRow(int tid, Transaction t, boolean write) {
		boolean detect = deadlockPolicy == DeadlockPolicy.DETECT;
		int permits = write ? numTasks : 1;
		if (detect) {
			acquireRowWithDetection(tid, t, write, permits);
			return;
		}

		synchronized (lockMonitor) {
			while (true) {
				t.checkAbort();
				if (rowLocks[tid].tryAcquire(permits)) {
					registerRowLock(tid, t, write);
					return;
				}
				abortConflictingTransactions(t, tid);
				waitForLock(t, tid, write ? "write" : "read");
			}
		}
	}

	private void acquireRowWithDetection(int tid, Transaction t, boolean write, int permits) {
		try {
			while (true) {
				t.checkAbort();
				synchronized (lockMonitor) {
					t.checkAbort();
					boolean queued = !waiting.isEmpty() && !blockers(t, tid, write).isEmpty();
					if (!queued && rowLocks[tid].tryAcquire(permits)) {
						waiting.remove(t);
						registerRowLock(tid, t, write);
						lockMonitor.notifyAll();
						return;
					}
					waiting.putIfAbsent(t, new LockRequest(tid, write));
				}

				boolean acquired;
				try {
					acquired = rowLocks[tid].tryAcquire(permits,
							DEADLOCK_DETECTION_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					throw new Transaction.TransactionAbortedException();
				}

				synchronized (lockMonitor) {
					if (acquired) {
						if (t.isAbortRequested()) {
							rowLocks[tid].release(permits);
							waiting.remove(t);
							lockMonitor.notifyAll();
							t.checkAbort();
						}
						waiting.remove(t);
						registerRowLock(tid, t, write);
						lockMonitor.notifyAll();
						return;
					}
					t.checkAbort();
					resolveDeadlock(t);
				}
			}
		} finally {
			synchronized (lockMonitor) {
				if (waiting.remove(t) != null) {
					lockMonitor.notifyAll();
				}
			}
		}
	}

	private void registerRowLock(int tid, Transaction t, boolean write) {
		if (write) {
			writeLockOwners[tid] = t;
			t.writeLockGranted(tid);
			return;
		}
		if (readLockOwners[tid] == null) {
			readLockOwners[tid] = new ArrayList<>();
		}
		readLockOwners[tid].add(t);
		t.readLockGranted(tid);
	}

	private List<Transaction> blockers(Transaction t, int tid, boolean write) {
		List<Transaction> result = new ArrayList<>();
		if (writeLockOwners[tid] != null) {
			result.add(writeLockOwners[tid]);
		}
		if (write && readLockOwners[tid] != null) {
			result.addAll(readLockOwners[tid]);
		}
		// An earlier conflicting request on the same row also blocks us.
		for (var entry : waiting.entrySet()) {
			if (entry.getKey() == t) {
				break;
			}
			LockRequest earlier = entry.getValue();
			if (earlier.row() == tid && (write || earlier.write())) {
				result.add(entry.getKey());
			}
		}
		return result;
	}

	private boolean findCycle(Transaction current, Transaction start, Set<Transaction> visited,
			List<Transaction> path) {
		LockRequest request = waiting.get(current);
		if (request == null || !visited.add(current)) {
			return false;
		}
		path.add(current);
		for (Transaction next : blockers(current, request.row(), request.write())) {
			if (next == start || findCycle(next, start, visited, path)) {
				return true;
			}
		}
		path.remove(path.size() - 1);
		return false;
	}

	private boolean resolveDeadlock(Transaction requester) {
		List<Transaction> cycle = new ArrayList<>();
		if (!findCycle(requester, requester, new HashSet<>(), cycle)) {
			return false;
		}
		Transaction victim = requester;
		StringBuilder chain = new StringBuilder();
		for (Transaction t : cycle) {
			chain.append(taskName(t)).append(" -> ");
			if (isPreferredVictim(t, victim)) {
				victim = t;
			}
		}
		if (victim.requestAbort()) {
			victim.recordDeadlockAbort();
			abortRequested();
		}
		waiting.remove(victim);
		lockMonitor.notifyAll();
		deadlocks++;
		System.out.println("Deadlock " + deadlocks + "  " + chain + taskName(requester)
				+ ", aborting " + taskName(victim));
		return true;
	}

	private boolean isPreferredVictim(Transaction candidate, Transaction current) {
		int abortCountComparison = Integer.compare(candidate.deadlockAbortCount(), current.deadlockAbortCount());
		return abortCountComparison < 0
				|| (abortCountComparison == 0 && candidate.timestamp().compareTo(current.timestamp()) > 0);
	}

	private String taskName(Transaction t) {
		return t instanceof Writer w ? "Writer " + w.task : "Reader";
	}

	public void getWriteLocks(final int[] tids, Transaction t) {
		int retryAttempt = 0;
		while (true) {
			int blockedTid = -1;
			synchronized (lockMonitor) {
				t.checkAbort();
				ArrayList<Integer> acquired = new ArrayList<Integer>(tids.length);
				for (int tid : tids) {
					if (!rowLocks[tid].tryAcquire(numTasks)) {
						blockedTid = tid;
						break;
					}
					acquired.add(tid);
				}
				if (blockedTid == -1) {
					for (int tid : acquired) {
						writeLockOwners[tid] = t;
						t.writeLockGranted(tid);
					}
					return;
				}
				for (int tid : acquired) {
					rowLocks[tid].release(numTasks);
				}
				lockMonitor.notifyAll();
				abortConflictingTransactions(t, blockedTid);
			}
			waitBeforeRetry(t, retryAttempt++);
		}
	}

	private void waitBeforeRetry(Transaction transaction, int retryAttempt) {
		transaction.checkAbort();
		try {
			Thread.sleep(retryDelayMillis(retryAttempt));
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new Transaction.TransactionAbortedException();
		}
		transaction.checkAbort();
	}

	private long retryDelayMillis(int retryAttempt) {
		if (retryStrategy == RetryStrategy.FIXED_DELAY) {
			return initialRetryDelayMillis;
		}
		long delay = initialRetryDelayMillis;
		for (int i = 0; i < retryAttempt && delay < maxRetryDelayMillis; i++) {
			if (delay > maxRetryDelayMillis / 2) {
				return maxRetryDelayMillis;
			}
			delay *= 2;
		}
		return Math.min(delay, maxRetryDelayMillis);
	}

	private void abortConflictingTransactions(Transaction requester, int tid) {
		if (deadlockPolicy == DeadlockPolicy.NONE) {
			return;
		}
		boolean aborted = false;
		Transaction writer = writeLockOwners[tid];
		if (writer != null && isHigherPriority(requester, writer)) {
			System.out.println(requester.toString()+" aborting "+writer.toString()+" for tuple "+tid);
			if (writer.requestAbort()) {
				aborted = true;
				abortRequested();
			}
		}
		ArrayList<Transaction> readers = readLockOwners[tid];
		if (readers != null) {
			for (Transaction reader : readers) {
				if (reader != requester && isHigherPriority(requester, reader)) {
					System.out.println(requester.toString()+" aborting "+reader.toString()+" for tuple "+tid);
					if (reader.requestAbort()) {
						aborted = true;
						abortRequested();
					}
				}
			}
		}
		if (aborted) {
			lockMonitor.notifyAll();
		}
	}

	private boolean isHigherPriority(Transaction requester, Transaction holder) {
		// WOUND_WAIT: older transaction kill younger transactions; YOUNGEST_WINS: well...
		return (deadlockPolicy == DeadlockPolicy.WOUND_WAIT && requester.timestamp().compareTo(holder.timestamp()) < 0)
				|| (deadlockPolicy == DeadlockPolicy.YOUNGEST_WINS && requester.timestamp().compareTo(holder.timestamp()) > 0);
	}

	private void waitForLock(Transaction requester, int tid, String lockType) {
		try {
			lockMonitor.wait(TIME_OUT * 1000);
			requester.checkAbort();
			if (deadlockPolicy != DeadlockPolicy.DETECT) {
				System.out.println(requester.toString()+" Waiting for "+lockType+" lock of tuple "+tid+" Deadlock?");
			}
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new Transaction.TransactionAbortedException();
		}
	}

	void commitAndReleaseLocks(Transaction transaction, Runnable markCommitted) {
		synchronized (lockMonitor) {
			transaction.checkAbort();
			markCommitted.run();
			for (int tid : new ArrayList<Integer>(transaction.myWriteLocks())) {
				releaseWriteLock(tid, transaction);
			}
			for (int tid : new ArrayList<Integer>(transaction.myReadLocks())) {
				releaseReadLock(tid, transaction);
			}
		}
	}
	
	/**
	 * Release a non exclusive lock on this tuple.
	 * @param tid
	 */
	public void releaseReadLock(final int tid, Transaction transaction){
		synchronized (lockMonitor) {
			if (readLockOwners[tid] == null || !readLockOwners[tid].remove(transaction)) {
				throw new IllegalStateException("Transaction does not hold a read lock on tuple " + tid);
			}
			transaction.readLockReleased(tid);
			rowLocks[tid].release();
			lockMonitor.notifyAll();
		}
	}
	
	/**
	 * Release an exclusive lock, by giving back all permits.
	 * @param tid
	 */
	public void releaseWriteLock(final int tid, Transaction transaction){
		synchronized (lockMonitor) {
			if (writeLockOwners[tid] != transaction) {
				throw new IllegalStateException("Transaction does not hold a write lock on tuple " + tid);
			}
			writeLockOwners[tid] = null;
			transaction.writeLockReleased(tid);
			rowLocks[tid].release(numTasks);
			lockMonitor.notifyAll();
		}
	}
	
	//You can play with these functions, but be careful. 
	void upgrateReadToWriteLock(final int tid){
		try {
			Semaphore s = this.rowLocks[tid];
			if(s.availablePermits()==numTasks) {
				System.err.println("I am sure you have no read lock on this tuple "+tid);
			}
			s.acquire(numTasks-1);//-1 Because we already use one permit for the read lock
		} catch (InterruptedException e) {
			e.printStackTrace();
		}
	}
	
	void downgrateWriteToReadLock(final int tid){
		Semaphore s = this.rowLocks[tid];
		if(s.availablePermits()!=0) {
			System.err.println("There are permits left. So, no one has an exclusive lock "+tid);
		}
		s.release(numTasks-1);//we keep one permit, i.e., a read lock preventing anybody from getting an exclusive lock on this tuple
	}
}
