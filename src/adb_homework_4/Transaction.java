package adb_homework_4;

import java.io.Serial;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Extends Java's runnable Interface with an additional rollback() method. And other stuff you need to manage transactions and avoid or release deadlocks.
 * 
 * For deadlock detection the Transaction should known what locks the hold, and what type they are.
 * @author b1074672
 *
 */
public abstract class  Transaction implements Runnable{
	static final AtomicLong NEXT_ID = new AtomicLong(0);
	private TxTimestamp timestamp;
	private boolean retrying;
	private final AtomicInteger deadlockAbortCount = new AtomicInteger();

	/**
	 * In this list you should manage all the read locks the transaction currently holds.
	 */
	ArrayList<Integer> myReadLocks = new ArrayList<Integer>();
	/**
	 * In this list you should manage all the write locks the transaction currently holds.
	 */
	ArrayList<Integer> myWriteLocks = new ArrayList<Integer>();
	/**
	 * true should indicate that the transaction was rolled back and thus needs t be started again.
	 */
	AtomicBoolean isRolledBack = new AtomicBoolean(false);
	private final AtomicBoolean abortRequested = new AtomicBoolean(false);

	public boolean begin_of_transaction() {
		if (!retrying) {
			timestamp = new TxTimestamp(System.currentTimeMillis(), NEXT_ID.getAndIncrement());
			deadlockAbortCount.set(0);
		}
		retrying = false;
		myReadLocks.clear();
		myWriteLocks.clear();
		isRolledBack.set(false);
		abortRequested.set(false);
		return true;
	}

	public TxTimestamp timestamp() {
		return timestamp;
	}

	boolean requestAbort() {
		return abortRequested.compareAndSet(false, true);
	}

	boolean isAbortRequested() {
		return abortRequested.get();
	}

	int deadlockAbortCount() {
		return deadlockAbortCount.get();
	}

	void recordDeadlockAbort() {
		deadlockAbortCount.incrementAndGet();
	}

	void checkAbort() {
		if (abortRequested.get()) {
			throw new TransactionAbortedException();
		}
	}

	void markRolledBack() {
		isRolledBack.set(true);
		retrying = true;
	}

	void readLockReleased(int id) {
		myReadLocks.remove(Integer.valueOf(id));
	}

	void writeLockReleased(int id) {
		myWriteLocks.remove(Integer.valueOf(id));
	}

	static final class TransactionAbortedException extends RuntimeException {
		@Serial
        private static final long serialVersionUID = 1L;
	}

	public record TxTimestamp(long millis, long seq) implements Comparable<TxTimestamp> {
		@Override
		public int compareTo(TxTimestamp other) {
			int cmp = Long.compare(this.millis, other.millis);
			return (cmp != 0) ? cmp : Long.compare(this.seq, other.seq);
		}
	}

	public ArrayList<Integer> myReadLocks() {
		return this.myReadLocks;
	}

	public ArrayList<Integer> myWriteLocks() {
		return this.myWriteLocks;
	}
	
	public abstract boolean rollback();
	
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void readLockGranted(final int id){
		myReadLocks.add(id);
	}
	/**
	 * If you do not change the LockingTable implementation, this method ensures that all the read locks you acquire are stored.
	 * @param id
	 */
	public void writeLockGranted(final int id){
		myWriteLocks.add(id);
	}
	
	public boolean isRolledBack() {
		return this.isRolledBack.get();
	}
	
}
