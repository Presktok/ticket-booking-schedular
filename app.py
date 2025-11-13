# (Full file — this is your original file with additions)
# I include the entire file here with the two new demo endpoints and small changes to process_booking_task
# to handle 'race' mode.

import threading
import time
import os
import random
import sys
import sqlite3
import webbrowser
import subprocess
import uuid
from collections import deque
from flask import Flask, render_template, request, jsonify, g, session
from flask_session import Session

app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-here-change-in-production'
app.config['SESSION_TYPE'] = 'filesystem'
app.config['SESSION_PERMANENT'] = False
Session(app)

# Database file name (you said you already have ticket_booking.db)
DATABASE = 'ticket_booking.db'

# ---------------- Global Simulation State ----------------
global_lock = threading.RLock()
# User-specific queues: user_id -> deque()
user_vip_queues = {}      # user_id -> deque()
user_normal_queues = {}   # user_id -> deque()
user_lower_queues = {}    # user_id -> deque()
system_logs = deque(maxlen=200)
payment_module_semaphore = threading.Semaphore(2)  # allow 2 concurrent payments for demo
# User-specific ready for payment: user_id -> process
user_process_ready_for_payment = {}

seat_locks = {}            # seat_id -> threading.Lock()
process_locks = {}         # process_name -> list of locks being waited for/held
deadlock_detected = False
deadlock_info = {}
payment_processes = set()  # names of processes currently in payment
user_processes = {}        # user_id -> set of process names

# ---------------- Database helpers ----------------
def get_db():
    if 'db' not in g:
        g.db = sqlite3.connect(DATABASE)
        g.db.row_factory = sqlite3.Row
    return g.db

@app.teardown_appcontext
def close_db(e=None):
    db = g.pop('db', None)
    if db is not None:
        db.close()

def init_database():
    """
    Initialize DB if missing. If DB exists, do not overwrite.
    Initialize seat_locks from seats in DB.
    """
    global seat_locks, process_locks, deadlock_detected, deadlock_info, payment_processes

    need_create = not os.path.exists(DATABASE)
    with sqlite3.connect(DATABASE) as db:
        cursor = db.cursor()
        # If DB needs creation, create seats table and sample seats
        if need_create:
            cursor.execute("""
                CREATE TABLE seats (
                    seat_id INTEGER PRIMARY KEY,
                    status TEXT DEFAULT 'available' NOT NULL,
                    booked_by TEXT
                )
            """)
            seats = [(101, 'available'), (102, 'available'), (103, 'available'), (104, 'available')]
            cursor.executemany("INSERT INTO seats (seat_id, status) VALUES (?, ?)", seats)
            db.commit()
            print("Created new database and sample seats.")
        else:
            # Ensure seats table exists; if not, create one
            cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='seats'")
            if not cursor.fetchone():
                cursor.execute("""
                    CREATE TABLE seats (
                        seat_id INTEGER PRIMARY KEY,
                        status TEXT DEFAULT 'available' NOT NULL,
                        booked_by TEXT
                    )
                """)
                seats = [(101, 'available'), (102, 'available'), (103, 'available'), (104, 'available')]
                cursor.executemany("INSERT INTO seats (seat_id, status) VALUES (?, ?)", seats)
                db.commit()
                print("Created seats table and sample seats in existing DB file.")
            else:
                print("Using existing database file. Seats preserved.")

        # Initialize seat_locks from DB seat_ids
        cursor.execute("SELECT seat_id FROM seats")
        seat_ids = [row[0] for row in cursor.fetchall()]
        seat_locks = {seat_id: threading.Lock() for seat_id in seat_ids}
        process_locks = {}
        deadlock_detected = False
        deadlock_info = {}
        payment_processes = set()
        log_event("Database initialized and seat locks created for seats: " + ", ".join(map(str, seat_ids)))

# ---------------- Logging ----------------
def log_event(message):
    timestamp = time.strftime("%H:%M:%S")
    entry = f"[{timestamp}] {message}"
    with global_lock:
        system_logs.append(entry)
    print(entry)

# ---------------- Utility: check for available seats ----------------
def check_for_available_seats():
    try:
        with sqlite3.connect(DATABASE) as db:
            cursor = db.cursor()
            cursor.execute("SELECT 1 FROM seats WHERE status = 'available' LIMIT 1")
            return cursor.fetchone() is not None
    except Exception as e:
        log_event(f"DBError in seat check: {e}")
        return False

# ---------------- Scheduler (kept from your original logic) ----------------
def schedule_next_process_safely(user_id=None):
    with global_lock:
        try_schedule_next_process(user_id)

def try_schedule_next_process(user_id=None):
    global user_process_ready_for_payment
    if user_id is None:
        # Schedule for all users
        for uid in list(user_vip_queues.keys()) + list(user_normal_queues.keys()) + list(user_lower_queues.keys()):
            try_schedule_next_process(uid)
        return
    
    # Determine how many are in payment
    processes_in_payment = len(payment_processes)
    max_concurrent_payments = 2

    # Get user-specific queues
    vip_queue = user_vip_queues.get(user_id, deque())
    normal_queue = user_normal_queues.get(user_id, deque())
    lower_queue = user_lower_queues.get(user_id, deque())
    process_ready_for_payment = user_process_ready_for_payment.get(user_id)

    # VIP preemption: ensure VIPs can be scheduled ahead
    if vip_queue:
        if processes_in_payment < max_concurrent_payments or (process_ready_for_payment and process_ready_for_payment.get('priority') != 'vip'):
            if process_ready_for_payment and process_ready_for_payment.get('priority') != 'vip' and processes_in_payment >= max_concurrent_payments:
                old_process = process_ready_for_payment
                priority = old_process.get('priority', 'normal')
                if priority == 'normal':
                    normal_queue.appendleft(old_process)
                    user_normal_queues[user_id] = normal_queue
                else:
                    lower_queue.appendleft(old_process)
                    user_lower_queues[user_id] = lower_queue
                log_event(f"PREEMPTION: '{old_process['name']}' moved back to its queue for a VIP.")
            vip_process = vip_queue.popleft()
            user_vip_queues[user_id] = vip_queue
            user_process_ready_for_payment[user_id] = vip_process
            log_event(f"Scheduler: Moved VIP '{vip_process['name']}' ({vip_process.get('username', 'Unknown')}) to Payment Terminal.")
            return

    # Non-VIP scheduling
    if (process_ready_for_payment is None or processes_in_payment < max_concurrent_payments) and check_for_available_seats():
        process_to_run = None
        if normal_queue:
            process_to_run = normal_queue.popleft()
            user_normal_queues[user_id] = normal_queue
            log_event(f"Scheduler: Moved '{process_to_run['name']}' ({process_to_run.get('username', 'Unknown')}) from NORMAL queue to Payment Terminal.")
        elif lower_queue:
            process_to_run = lower_queue.popleft()
            user_lower_queues[user_id] = lower_queue
            log_event(f"Scheduler: Moved '{process_to_run['name']}' ({process_to_run.get('username', 'Unknown')}) from LOWER queue to Payment Terminal.")
        if process_to_run:
            user_process_ready_for_payment[user_id] = process_to_run

# ---------------- Core booking task (DEADLOCK + RACE DEMOS) ----------------
def process_booking_task(process):
    """
    Deadlock demo task:
      - If 'secondary_seat_id' present: acquire primary lock, sleep, then attempt secondary lock WITHOUT timeout -> can block indefinitely (deadlock)
      - If 'race' flag present and single-seat: do direct DB write without acquiring seat lock (race condition)
      - Otherwise: single-seat timed acquire path
    """
    global deadlock_detected, deadlock_info, process_locks, payment_processes
    process_name = process['name']
    primary_seat = process['target_seat_id']
    secondary_seat = process.get('secondary_seat_id')
    process_priority = process.get('priority', 'normal')
    race_mode = process.get('race', False)

    log_event(f"Process '{process_name}' is WAITING for the Payment Module... (race={race_mode}, secondary={secondary_seat})")

    # VIP preemption before entering
    with global_lock:
        if vip_queue and process_priority != 'vip':
            log_event(f"PREEMPTION: '{process_name}' preempted by VIP before payment processing.")
            if process_priority == 'normal':
                normal_queue.appendleft(process)
            else:
                lower_queue.appendleft(process)
            threading.Thread(target=schedule_next_process_safely, daemon=True).start()
            return

    # Acquire payment semaphore
    payment_module_semaphore.acquire()
    with global_lock:
        payment_processes.add(process_name)
        log_event(f"💰 '{process_name}' ENTERED Payment Module (Active payments: {len(payment_processes)})")

    seat_lock_primary = None
    seat_lock_secondary = None
    acquired_primary = False
    acquired_secondary = False

    try:
        log_event(f"Process '{process_name}' has ENTERED the Payment Module (Critical Section).")
        time.sleep(0.3)  # small sync delay

        # VIP preemption during payment
        with global_lock:
            if vip_queue and process_priority != 'vip':
                log_event(f"PREEMPTION: '{process_name}' preempted by VIP during payment processing.")
                user_id = process.get('user_id')
                if user_id:
                    if process_priority == 'normal':
                        normal_queue = user_normal_queues.get(user_id, deque())
                        normal_queue.appendleft(process)
                        user_normal_queues[user_id] = normal_queue
                    else:
                        lower_queue = user_lower_queues.get(user_id, deque())
                        lower_queue.appendleft(process)
                        user_lower_queues[user_id] = lower_queue
                    threading.Thread(target=schedule_next_process_safely, args=(user_id,), daemon=True).start()
                return

        # Single-seat path (race mode or timed acquire)
        if not secondary_seat:
            # If race_mode -> skip seat lock and write directly (simulates race condition)
            if race_mode:
                log_event(f"🏁 RACE MODE: '{process_name}' will attempt direct DB write for Seat {primary_seat} (NO LOCK).")
                try:
                    with sqlite3.connect(DATABASE) as db:
                        cursor = db.cursor()
                        # Intentionally read then write without locking to cause race
                        cursor.execute("SELECT seat_id, status FROM seats WHERE seat_id = ?", (primary_seat,))
                        row = cursor.fetchone()
                        if row and row[1] == 'available':
                            # Sleep small random to increase chance of both writers interleaving
                            time.sleep(random.uniform(0.1, 0.5))
                            cursor.execute("UPDATE seats SET status = 'booked', booked_by = ? WHERE seat_id = ?", (process_name, primary_seat))
                            db.commit()
                            log_event(f"RACE RESULT: '{process_name}' wrote BOOKED for Seat {primary_seat}.")
                        else:
                            log_event(f"RACE RESULT: '{process_name}' found Seat {primary_seat} not available.")
                except Exception as e:
                    log_event(f"ERROR RACE booking '{process_name}': {e}")
                finally:
                    with global_lock:
                        payment_processes.discard(process_name)
                    try:
                        payment_module_semaphore.release()
                    except:
                        pass
                    log_event(f"Process '{process_name}' has EXITED the Payment Module (race mode).")
                    threading.Thread(target=schedule_next_process_safely, daemon=True).start()
                    return

            # Normal single-seat behavior with timed lock acquire
            log_event(f"⚠️ '{process_name}' attempting to acquire lock for Seat {primary_seat} (single-seat flow).")
            with global_lock:
                if primary_seat not in seat_locks:
                    seat_locks[primary_seat] = threading.Lock()
                process_locks.setdefault(process_name, []).append({
                    'seat_id': primary_seat,
                    'status': 'waiting',
                    'timestamp': time.time()
                })

            seat_lock_primary = seat_locks[primary_seat]
            try:
                acquired_primary = seat_lock_primary.acquire(timeout=1.0)
            except Exception:
                acquired_primary = False

            if not acquired_primary:
                with global_lock:
                    deadlock_detected = True
                    deadlock_info.setdefault('processes', []).append({
                        'process': process_name,
                        'waiting_for_seat': primary_seat,
                        'timestamp': time.time(),
                        'status': 'blocked'
                    })
                    deadlock_info['seat'] = primary_seat
                    deadlock_info['detected_at'] = time.time()
                log_event(f"🚫 '{process_name}' could not acquire Seat {primary_seat} within timeout. Aborting to avoid indefinite block.")
                # Requeue for later attempt
                user_id = process.get('user_id')
                if user_id:
                    with global_lock:
                        if process_priority == 'vip':
                            vip_queue = user_vip_queues.get(user_id, deque())
                            vip_queue.appendleft(process)
                            user_vip_queues[user_id] = vip_queue
                        elif process_priority == 'normal':
                            normal_queue = user_normal_queues.get(user_id, deque())
                            normal_queue.appendleft(process)
                            user_normal_queues[user_id] = normal_queue
                        else:
                            lower_queue = user_lower_queues.get(user_id, deque())
                            lower_queue.appendleft(process)
                            user_lower_queues[user_id] = lower_queue
                with global_lock:
                    payment_processes.discard(process_name)
                try:
                    payment_module_semaphore.release()
                except:
                    pass
                return

            with global_lock:
                for lock_info in process_locks.get(process_name, []):
                    if lock_info['seat_id'] == primary_seat:
                        lock_info['status'] = 'acquired'
                log_event(f"✅ '{process_name}' ACQUIRED lock for Seat {primary_seat}")

            # Try booking
            with sqlite3.connect(DATABASE) as db:
                cursor = db.cursor()
                cursor.execute("SELECT seat_id FROM seats WHERE seat_id = ? AND status = 'available'", (primary_seat,))
                result = cursor.fetchone()
                if result:
                    cursor.execute("UPDATE seats SET status = 'booked', booked_by = ? WHERE seat_id = ?", (process_name, primary_seat))
                    db.commit()
                    log_event(f"SUCCESS: Process '{process_name}' booked Seat {primary_seat}.")
                else:
                    log_event(f"FAILURE: Process '{process_name}' could not book Seat {primary_seat} (already taken).")

            # Release
            try:
                seat_lock_primary.release()
                log_event(f"🔓 '{process_name}' RELEASED lock for Seat {primary_seat}")
            except Exception:
                pass
            with global_lock:
                payment_processes.discard(process_name)
            try:
                payment_module_semaphore.release()
            except:
                pass
            # schedule next process
            user_id = process.get('user_id')
            threading.Thread(target=schedule_next_process_safely, args=(user_id,), daemon=True).start()
            return

        # DEADLOCK demo path (circular wait)
        log_event(f"⚠️ DEADLOCK-DEMO: '{process_name}' will acquire Seat {primary_seat} then attempt Seat {secondary_seat} (no timeout on second acquire).")
        with global_lock:
            # ensure locks exist
            if primary_seat not in seat_locks:
                seat_locks[primary_seat] = threading.Lock()
            if secondary_seat not in seat_locks:
                seat_locks[secondary_seat] = threading.Lock()
            process_locks.setdefault(process_name, []).append({
                'seat_id': primary_seat,
                'status': 'waiting',
                'timestamp': time.time()
            })
            process_locks.setdefault(process_name, []).append({
                'seat_id': secondary_seat,
                'status': 'waiting',
                'timestamp': time.time()
            })
            if len(payment_processes) > 1:
                other_processes = [p for p in payment_processes if p != process_name]
                if other_processes:
                    log_event(f"🚨 DEADLOCK RISK: Multiple processes in payment! '{process_name}' competing with: {other_processes}")

        seat_lock_primary = seat_locks[primary_seat]
        seat_lock_secondary = seat_locks[secondary_seat]

        # 1) Acquire primary (we hold it)
        log_event(f"🔒 '{process_name}' acquiring PRIMARY Seat lock {primary_seat} (HOLD for demo).")
        seat_lock_primary.acquire()
        acquired_primary = True
        with global_lock:
            for lock_info in process_locks.get(process_name, []):
                if lock_info['seat_id'] == primary_seat:
                    lock_info['status'] = 'acquired'
        log_event(f"✅ '{process_name}' ACQUIRED PRIMARY Seat {primary_seat} and is HOLDING it.")

        # pause to let other process acquire its primary
        time.sleep(0.8)

        # 2) Attempt to acquire secondary WITHOUT timeout (this blocks indefinitely if other holds it)
        log_event(f"🔒 '{process_name}' attempting to acquire SECONDARY Seat lock {secondary_seat} (this will BLOCK indefinitely if another process holds it).")

        # Do a short try to detect immediate contention and record deadlock info for status
        short_try = seat_lock_secondary.acquire(timeout=0.25)
        if not short_try:
            with global_lock:
                deadlock_detected = True
                deadlock_info.setdefault('processes', [])
                if not any(p['process'] == process_name for p in deadlock_info.get('processes', [])):
                    deadlock_info['processes'].append({
                        'process': process_name,
                        'waiting_for_seat': secondary_seat,
                        'timestamp': time.time(),
                        'status': 'blocked'
                    })
                deadlock_info['seat'] = secondary_seat
                deadlock_info['detected_at'] = time.time()
                other_blocked = [p for p in process_locks.keys() if p != process_name and p in payment_processes]
                if other_blocked:
                    log_event(f"🔗 DEADLOCK CHAIN (possible): {[process_name] + other_blocked}")

            log_event(f"🚫 '{process_name}' could not acquire SECONDARY Seat {secondary_seat} with short timeout. Now BLOCKING indefinitely to demonstrate DEADLOCK.")
            # BLOCKING call - intentional deadlock
            seat_lock_secondary.acquire()  # blocks indefinitely in true deadlock scenario
            acquired_secondary = True
        else:
            acquired_secondary = True
            with global_lock:
                for lock_info in process_locks.get(process_name, []):
                    if lock_info['seat_id'] == secondary_seat:
                        lock_info['status'] = 'acquired'
            log_event(f"✅ '{process_name}' ACQUIRED SECONDARY Seat {secondary_seat} (no deadlock in this run).")

        # If both locks acquired (rare for deadlock demo), book primary seat
        with sqlite3.connect(DATABASE) as db:
            cursor = db.cursor()
            cursor.execute("SELECT seat_id FROM seats WHERE seat_id = ? AND status = 'available'", (primary_seat,))
            r = cursor.fetchone()
            if r:
                cursor.execute("UPDATE seats SET status = 'booked', booked_by = ? WHERE seat_id = ?", (process_name, primary_seat))
                db.commit()
                log_event(f"SUCCESS: '{process_name}' booked Seat {primary_seat}.")
            else:
                log_event(f"FAILURE: '{process_name}' could not book Seat {primary_seat} (already taken).")

        # release in reverse order
        try:
            if acquired_secondary:
                seat_lock_secondary.release()
                log_event(f"🔓 '{process_name}' RELEASED SECONDARY Seat {secondary_seat}")
        except Exception:
            pass

        try:
            if acquired_primary:
                seat_lock_primary.release()
                log_event(f"🔓 '{process_name}' RELEASED PRIMARY Seat {primary_seat}")
        except Exception:
            pass

    except Exception as e:
        log_event(f"ERROR in '{process_name}': {e}")
        import traceback
        log_event(traceback.format_exc())
    finally:
        with global_lock:
            payment_processes.discard(process_name)
            if process_name in process_locks:
                del process_locks[process_name]
        try:
            payment_module_semaphore.release()
        except Exception:
            pass
        log_event(f"Process '{process_name}' has EXITED the Payment Module.")
        user_id = process.get('user_id')
        threading.Thread(target=schedule_next_process_safely, args=(user_id,), daemon=True).start()

# ---------------- Flask Routes ----------------
@app.route('/')
def index():
    # Initialize user session if not exists
    if 'user_id' not in session:
        session['user_id'] = str(uuid.uuid4())
        session['username'] = f"User-{session['user_id'][:8]}"
        with global_lock:
            user_vip_queues[session['user_id']] = deque()
            user_normal_queues[session['user_id']] = deque()
            user_lower_queues[session['user_id']] = deque()
            user_processes[session['user_id']] = set()
            log_event(f"New user session created: {session['username']} (ID: {session['user_id'][:8]})")
    return render_template('index.html', username=session.get('username', 'Guest'))

@app.route('/add_process', methods=['POST'])
def add_process():
    # Ensure user session exists
    if 'user_id' not in session:
        session['user_id'] = str(uuid.uuid4())
        session['username'] = f"User-{session['user_id'][:8]}"
        with global_lock:
            user_vip_queues[session['user_id']] = deque()
            user_normal_queues[session['user_id']] = deque()
            user_lower_queues[session['user_id']] = deque()
            user_processes[session['user_id']] = set()
    
    user_id = session['user_id']
    username = session.get('username', f"User-{user_id[:8]}")
    data = request.get_json()
    process_name = data.get('name', 'Unnamed')
    priority = data.get('priority', 'normal')
    user_selected_seat = data.get('target_seat_id')

    with global_lock:
        # Get user-specific queues
        vip_queue = user_vip_queues.get(user_id, deque())
        normal_queue = user_normal_queues.get(user_id, deque())
        lower_queue = user_lower_queues.get(user_id, deque())
        
        targeted_seats = set()
        for p in vip_queue: targeted_seats.add(p['target_seat_id'])
        for p in normal_queue: targeted_seats.add(p['target_seat_id'])
        for p in lower_queue: targeted_seats.add(p['target_seat_id'])

        db = get_db()
        cursor = db.cursor()
        cursor.execute("SELECT seat_id FROM seats WHERE status = 'available'")
        db_available_seats = {row[0] for row in cursor.fetchall()}

        # allow multiple processes to target same seat for deadlock demo
        if user_selected_seat:
            # validate seat exists
            cursor.execute("SELECT seat_id FROM seats WHERE seat_id = ?", (user_selected_seat,))
            if not cursor.fetchone():
                log_event(f"Failed to create new process '{process_name}' for {username}: Selected seat {user_selected_seat} does not exist.")
                return jsonify(success=False, message=f"Seat {user_selected_seat} does not exist.")
            target_seat_id = user_selected_seat
            log_event(f"{username} '{process_name}' selected seat {target_seat_id}.")
        else:
            # choose random available seat that is not targeted (to avoid immediate conflict)
            truly_available_seats = list(db_available_seats - targeted_seats)
            if not truly_available_seats:
                log_event(f"Failed to create new process '{process_name}' for {username}: No available seats to target.")
                return jsonify(success=False, message="No available seats to target.")
            target_seat_id = random.choice(truly_available_seats)
            log_event(f"Random seat {target_seat_id} assigned to {username}'s process '{process_name}'.")

        process = {
            'name': f"{process_name}-{target_seat_id}",
            'priority': priority,
            'target_seat_id': target_seat_id,
            'user_id': user_id,
            'username': username
        }

        if priority == 'vip':
            vip_queue.append(process)
            user_vip_queues[user_id] = vip_queue
            log_event(f"{username}: New process '{process['name']}' added to VIP queue (targets seat {target_seat_id}).")
        elif priority == 'normal':
            normal_queue.append(process)
            user_normal_queues[user_id] = normal_queue
            log_event(f"{username}: New process '{process['name']}' added to NORMAL queue (targets seat {target_seat_id}).")
        else:
            lower_queue.append(process)
            user_lower_queues[user_id] = lower_queue
            log_event(f"{username}: New process '{process['name']}' added to LOWER queue (targets seat {target_seat_id}).")

        user_processes.setdefault(user_id, set()).add(process['name'])
        try_schedule_next_process(user_id)

    return jsonify(success=True, username=username)

@app.route('/pay', methods=['POST'])
def pay_for_booking():
    # Ensure user session exists
    if 'user_id' not in session:
        return jsonify(success=False, message="No user session found.")
    
    user_id = session['user_id']
    process_to_book = None

    with global_lock:
        process_to_book = user_process_ready_for_payment.get(user_id)
        if process_to_book:
            # Verify the process belongs to this user
            if process_to_book.get('user_id') != user_id:
                return jsonify(success=False, message="Process does not belong to this user.")
            user_process_ready_for_payment[user_id] = None
            try_schedule_next_process(user_id)

    if process_to_book:
        username = process_to_book.get('username', 'Unknown')
        log_event(f"{username} triggered payment for '{process_to_book['name']}'.")
        booking_thread = threading.Thread(target=process_booking_task, args=(process_to_book,))
        booking_thread.start()
        return jsonify(success=True)
    return jsonify(success=False, message="No process ready for payment.")

@app.route('/status')
def get_status():
    # Ensure user session exists
    if 'user_id' not in session:
        session['user_id'] = str(uuid.uuid4())
        session['username'] = f"User-{session['user_id'][:8]}"
        with global_lock:
            user_vip_queues[session['user_id']] = deque()
            user_normal_queues[session['user_id']] = deque()
            user_lower_queues[session['user_id']] = deque()
            user_processes[session['user_id']] = set()
    
    user_id = session['user_id']
    username = session.get('username', f"User-{user_id[:8]}")
    
    try:
        with global_lock:
            with sqlite3.connect(DATABASE) as db:
                cursor = db.cursor()
                cursor.execute("SELECT seat_id, status, booked_by FROM seats ORDER BY seat_id")
                seats = [{"id": r[0], "status": r[1], "booked_by": r[2]} for r in cursor.fetchall()]

            # Get user-specific queues
            vip_queue = list(user_vip_queues.get(user_id, deque()))
            normal_queue = list(user_normal_queues.get(user_id, deque()))
            lower_queue = list(user_lower_queues.get(user_id, deque()))
            process_ready_for_payment = user_process_ready_for_payment.get(user_id)

            return jsonify({
                'username': username,
                'user_id': user_id[:8],  # Show shortened ID
                'vip_queue': vip_queue,
                'normal_queue': normal_queue,
                'lower_queue': lower_queue,
                'logs': list(system_logs),
                'seats': seats,
                'ready_for_payment': process_ready_for_payment,
                'deadlock_detected': deadlock_detected,
                'deadlock_info': deadlock_info,
                'process_locks': process_locks,
                'payment_processes': list(payment_processes)
            })
    except Exception as e:
        log_event(f"Error in /status: {e}")
        return jsonify({"error": str(e)}), 500

@app.route('/reset', methods=['POST'])
def reset_simulation():
    # Ensure user session exists
    if 'user_id' not in session:
        return jsonify(success=False, message="No user session found.")
    
    user_id = session['user_id']
    username = session.get('username', f"User-{user_id[:8]}")
    
    global deadlock_detected, deadlock_info, process_locks, seat_locks, payment_processes
    with global_lock:
        # Reset only this user's queues
        user_vip_queues[user_id] = deque()
        user_normal_queues[user_id] = deque()
        user_lower_queues[user_id] = deque()
        user_process_ready_for_payment[user_id] = None
        user_processes[user_id] = set()
        
        # Clear deadlock info (shared state)
        deadlock_detected = False
        deadlock_info = {}
        process_locks = {}
        payment_processes = set()

        # reset DB seats to available (shared across all users)
        try:
            with sqlite3.connect(DATABASE) as db:
                cursor = db.cursor()
                cursor.execute("UPDATE seats SET status = 'available', booked_by = NULL")
                db.commit()
                cursor.execute("SELECT seat_id FROM seats")
                seat_ids = [row[0] for row in cursor.fetchall()]
                seat_locks = {seat_id: threading.Lock() for seat_id in seat_ids}
            log_event(f"--- {username} RESET THEIR SIMULATION ---")
        except Exception as e:
            log_event(f"Error during reset: {e}")

    return jsonify(success=True)

# ---------- Endpoint to enqueue a classic deadlock pair ----------
@app.route('/create_deadlock_pair', methods=['GET', 'POST'])
def create_deadlock_pair():
    """
    Create two normal processes that will deadlock in the circular-wait pattern:
      - P1: primary -> seat1, secondary -> seat2
      - P2: primary -> seat2, secondary -> seat1
    After enqueuing, call /pay twice to move both into payment and trigger the deadlock.
    """
    data = request.get_json(silent=True) or request.args
    try:
        s1 = int(data.get('seat1'))
        s2 = int(data.get('seat2'))
    except Exception:
        return jsonify(success=False, message="Provide seat1 and seat2 as integers."), 400

    with sqlite3.connect(DATABASE) as db:
        cursor = db.cursor()
        cursor.execute("SELECT seat_id FROM seats WHERE seat_id IN (?, ?)", (s1, s2))
        rows = {r[0] for r in cursor.fetchall()}
        if s1 not in rows or s2 not in rows:
            return jsonify(success=False, message="One or both seat IDs do not exist."), 400

    p1 = {'name': f"DL-{s1}->{s2}", 'priority': 'normal', 'target_seat_id': s1, 'secondary_seat_id': s2}
    p2 = {'name': f"DL-{s2}->{s1}", 'priority': 'normal', 'target_seat_id': s2, 'secondary_seat_id': s1}

    with global_lock:
        normal_queue.append(p1)
        normal_queue.append(p2)
        log_event(f"Created DEADLOCK PAIR: {p1['name']} and {p2['name']} targeting seats {s1} and {s2}.")
        try_schedule_next_process()

    return jsonify(success=True, message="Deadlock pair enqueued. Trigger /pay twice to start both processes.")

# ---------- NEW: Same-seat race demo endpoint ----------
@app.route('/demo_same_seat_race', methods=['GET'])
def demo_same_seat_race():
    """
    Enqueue two race-mode processes targeting the same seat, and start them immediately (bypass scheduler)
    so they attempt direct DB writes without locks and may both succeed (race condition).
    Usage: /demo_same_seat_race?seat=101
    """
    seat = request.args.get('seat', type=int)
    if not seat:
        return jsonify(success=False, message="Provide seat query parameter, e.g. ?seat=101"), 400

    # validate seat exists
    with sqlite3.connect(DATABASE) as db:
        cursor = db.cursor()
        cursor.execute("SELECT seat_id FROM seats WHERE seat_id = ?", (seat,))
        if not cursor.fetchone():
            return jsonify(success=False, message=f"Seat {seat} does not exist."), 400

    # create two race processes that skip locks for single-seat path
    p1 = {'name': f"RACE-{seat}-A", 'priority': 'normal', 'target_seat_id': seat, 'race': True}
    p2 = {'name': f"RACE-{seat}-B", 'priority': 'normal', 'target_seat_id': seat, 'race': True}

    log_event(f"Created RACE pair for Seat {seat}: {p1['name']} and {p2['name']} (direct DB writes, NO LOCK)")

    # start both immediately in separate threads to maximize concurrency
    threading.Thread(target=process_booking_task, args=(p1,), daemon=True).start()
    threading.Thread(target=process_booking_task, args=(p2,), daemon=True).start()

    return jsonify(success=True, message=f"Started race-mode pair for seat {seat}. Check logs and /status.")

# ---------- NEW: Auto-deadlock pair starter (calls create_deadlock_pair then triggers two pay calls) ----------
@app.route('/demo_deadlock_pair', methods=['GET'])
def demo_deadlock_pair():
    """
    Convenience endpoint: creates deadlock pair for seat1 & seat2, schedules them and triggers /pay twice
    so they enter payment and the deadlock path runs.
    Usage: /demo_deadlock_pair?seat1=101&seat2=102
    """
    data = request.args
    try:
        s1 = int(data.get('seat1'))
        s2 = int(data.get('seat2'))
    except Exception:
        return jsonify(success=False, message="Provide seat1 and seat2 as integers."), 400

    # use existing create_deadlock_pair logic to enqueue
    with sqlite3.connect(DATABASE) as db:
        cursor = db.cursor()
        cursor.execute("SELECT seat_id FROM seats WHERE seat_id IN (?, ?)", (s1, s2))
        rows = {r[0] for r in cursor.fetchall()}
        if s1 not in rows or s2 not in rows:
            return jsonify(success=False, message="One or both seat IDs do not exist."), 400

    p1 = {'name': f"DL-{s1}->{s2}", 'priority': 'normal', 'target_seat_id': s1, 'secondary_seat_id': s2}
    p2 = {'name': f"DL-{s2}->{s1}", 'priority': 'normal', 'target_seat_id': s2, 'secondary_seat_id': s1}

    with global_lock:
        normal_queue.append(p1)
        normal_queue.append(p2)
        log_event(f"(Auto demo) Created DEADLOCK PAIR: {p1['name']} and {p2['name']}")
        try_schedule_next_process()

    # Trigger /pay twice to move both into payment (best-effort)
    def trigger_pay_twice():
        # small delay to allow scheduler to set ready_for_payment
        time.sleep(0.4)
        for _ in range(2):
            with global_lock:
                global process_ready_for_payment
                if process_ready_for_payment:
                    proc = process_ready_for_payment
                    process_ready_for_payment = None
                    log_event(f"(Auto demo) Triggering payment for '{proc['name']}'")
                    threading.Thread(target=process_booking_task, args=(proc,), daemon=True).start()
                else:
                    log_event("(Auto demo) No process ready to pay at this moment")
            time.sleep(0.1)

    threading.Thread(target=trigger_pay_twice, daemon=True).start()

    return jsonify(success=True, message=f"Deadlock pair enqueued for {s1} & {s2} and payment triggered (auto). Check logs and /status.")

# ---------------- Start server with optional auto-open browsers ----------------
def try_open_default_browser(url):
    try:
        webbrowser.open(url)
        log_event(f"Opened default browser to {url}")
    except Exception as e:
        log_event(f"Could not open default browser automatically: {e}")

def try_open_brave(url):
    # Try common locations / commands for Brave on Windows/macOS/Linux
    tried = []
    try:
        if sys.platform.startswith('win'):
            # Windows default installation path
            paths = [
                r"C:\Program Files\BraveSoftware\Brave-Browser\Application\brave.exe",
                r"C:\Program Files (x86)\BraveSoftware\Brave-Browser\Application\brave.exe"
            ]
            for p in paths:
                tried.append(p)
                if os.path.exists(p):
                    subprocess.Popen([p, url])
                    log_event("Opened Brave browser (Windows) to " + url)
                    return True
        elif sys.platform == 'darwin':
            # macOS
            app_path = "/Applications/Brave Browser.app"
            tried.append(app_path)
            if os.path.exists(app_path):
                subprocess.Popen(["open", "-a", "Brave Browser", url])
                log_event("Opened Brave browser (macOS) to " + url)
                return True
        else:
            # Linux - try common command names
            for cmd in ("brave-browser", "brave"):
                tried.append(cmd)
                try:
                    subprocess.Popen([cmd, url])
                    log_event("Opened Brave browser (Linux) to " + url)
                    return True
                except Exception:
                    pass
    except Exception as e:
        log_event(f"Attempt to open Brave failed: {e} (tried: {tried})")
    log_event("Brave auto-open not successful; please open Brave manually and point to: " + url)
    return False

if __name__ == '__main__':
    init_database()
    url = "http://127.0.0.1:8080"
    # Launch default browser (likely Chrome if default)
    try_open_default_browser(url)
    # Try open Brave as well (best-effort)
    try_open_brave(url)

    log_event("Starting Ticket Booking Scheduler on http://127.0.0.1:8080")
    # Note: use_reloader=False to avoid spawning two processes which can duplicate threads/logs
    app.run(host='127.0.0.1', port=8080, debug=True, use_reloader=False)
