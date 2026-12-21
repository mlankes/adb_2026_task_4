package adb_homework_4;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * This is simply a task attempting to hold many write locks for long time and updating major parts of the database.
 * @author Martin Schaeler martin.schaeler@kit.edu
 *
 *# Permission is hereby granted, free of charge, to any person obtaining a copy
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
public class Writer extends Transaction  {
	final int task;
	/**
	 * Contains the id's of the tuples that shall be updated.
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	final int[] ids_to_update;
	/** Indicates whether the results of this transaction should be visible already. Is only used for checking by the reader.*/
	final public AtomicBoolean comitted = new AtomicBoolean(false); 
	final LockingTable table;
	final ArrayList<double[]> beforeImages= new ArrayList<double[]>();
	
	/**
	 * 
	 * @param id - some unique id
	 * @param t  - which table to we write to?
	 */
	public Writer(int id, LockingTable t){
		this.task  = id;
		this.table = t;
		this.ids_to_update = new int[LockingTable.numQueriesPerTask];
		getTuplesForUpdate();
	}

	/**
	 * (1) The id's must not be ordered. 
	 * (2) The id's must not contain duplicates. Otherwise, we will lock the table multiple times.
	 */
	private void getTuplesForUpdate() {
		for(int q=0;q<ids_to_update.length;q++) { 
			int id;
			while(contains((id = table.rand.nextInt(table.numTuples)),this.ids_to_update));
			ids_to_update[q] = id;
		}
	}

	private boolean contains(int id, int[] array) {
		for(int v : array ) {
			if(v==id) {
				return true;
			}
		}
		return false;
	}

	@Override
	public void run() {
		table.writerTaskStarted();
		int retryAttempt = 0;
		while (true) {
			begin_of_transaction();
			beforeImages.clear();
			try {
				if(table.isolationLevel == LockingTable.USE_TABLE_LOCKS) {
					table.getTableLock();
					update();
					comitted.set(true);
					table.releaseTableLock();
				}else if(table.isolationLevel == LockingTable.REPEATABLE_READ) {
					update_repeatable_read();
					commitAndReleaseLocks();
				}else if(table.isolationLevel == LockingTable.READ_COMMITED) {
					update_read_commited();
					commitAndReleaseLocks();
				}else if(table.isolationLevel == LockingTable.READ_UN_COMMITED) {
					update();
					comitted.set(true);
				}else{
					throw new IllegalStateException("Unsupported isolation level " + table.isolationLevel);
				}
				break;
			} catch (TransactionAbortedException aborted) {
				comitted.set(false);
				rollback();
				markRolledBack();
				if (table.deadlockPolicy == LockingTable.DeadlockPolicy.DETECT) {
					table.waitAfterAbort(retryAttempt++);
				}
			}
		}
		
		System.out.println("Done task "+task+". I am finisher number "+table.writerTaskFinished());
	}

	void update_repeatable_read() {
		if(table.lockingStrategy == LockingTable.LockingStrategy.TYPICAL) {
			for (int tid : ids_to_update) {
				checkAbort();
				table.getWriteLock(tid, this);
				double new_value = table.rand.nextDouble() * table.maxValue;//some hopefully different value
				beforeImages.add(table.update(tid, task, new_value));
			}
		}
		else if(table.lockingStrategy == LockingTable.LockingStrategy.ATOMIC_LOCKING) {
			table.getWriteLocks(ids_to_update, this);
			for (int tid : ids_to_update) {
				checkAbort();
				double new_value = table.rand.nextDouble() * table.maxValue;//some hopefully different value
				beforeImages.add(table.update(tid, task, new_value));
			}
		}
	}

	void update_read_commited() {
		if(table.lockingStrategy == LockingTable.LockingStrategy.TYPICAL) {
			for(int tid : ids_to_update) {
				checkAbort();
				table.getWriteLock(tid, this);
				double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
				beforeImages.add(table.update(tid,task,new_value));
			}
		} else if(table.lockingStrategy == LockingTable.LockingStrategy.ATOMIC_LOCKING) {
			table.getWriteLocks(ids_to_update, this);
			for(int tid : ids_to_update) {
				checkAbort();
				double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
				beforeImages.add(table.update(tid,task,new_value));
			}
		}
	}

	private void commitAndReleaseLocks() {
		table.commitAndReleaseLocks(this, new Runnable() {
			@Override
			public void run() {
				comitted.set(true);
			}
		});
	}
	
	/**
	 * Called if table.isolationLevel == LockingTable.USE_TABLE_LOCKS (after getting the table lock), or in case no locks are use at all (table.isolationLevel == LockingTable.READ_UN_COMMITED). 
	 */
	private void update() {
		for(int tid : ids_to_update) {
			double new_value = table.rand.nextDouble()*table.maxValue;//some hopefully different value
			table.update(tid,task,new_value);
		}
	}
	
	public String toString() {
		return "Task "+task +" updating "+ ( (ids_to_update.length < 10 ) ? Arrays.toString(ids_to_update) : "["+ids_to_update[0]+", "+ids_to_update[1]+", "+ids_to_update[2]+", ... ");
	}

	@Override
	public boolean rollback() {
		try {
			if (beforeImages.size() > myWriteLocks.size()) {
				throw new IllegalStateException("Every before-image must have a held write lock");
			}
			for (int i = beforeImages.size() - 1; i >= 0; i--) {
				table.restoreOldTupleValues(beforeImages.get(i), myWriteLocks.get(i));
			}
		} finally {
			for (int tid : new ArrayList<Integer>(myWriteLocks)) {
				table.releaseWriteLock(tid, this);
			}
			for (int tid : new ArrayList<Integer>(myReadLocks)) {
				table.releaseReadLock(tid, this);
			}
			beforeImages.clear();
		}
		return true;
	}
}
