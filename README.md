# 🎫 Ticket Booking Scheduler

A real-time ticket booking system with priority-based scheduling, seat selection, and deadlock-free operation.

## ✨ Features

- **🎯 User Seat Selection** - Choose your preferred seat from available options
- **⚡ Priority-Based Scheduling** - VIP, Normal, and Lower priority queues
- **💳 Interactive Payment Terminal** - Real-time payment processing
- **🔄 Real-time Updates** - Live status monitoring and queue updates
- **🎉 Confirmation Popups** - Payment and booking confirmation messages
- **🛡️ Thread-Safe Operation** - Safe concurrent processing
- **📊 System Logs** - Real-time activity monitoring

## 🚀 Quick Start

### Prerequisites
- Python 3.7+
- Web browser

### Installation
1. **Clone or download** the project
2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
3. **Run the application:**
   ```bash
   python app.py
   ```
4. **Open your browser** and go to: `http://localhost:8080`

## 🎮 How to Use

1. **Enter your name** in the process name field
2. **Select priority level** (VIP/Normal/Lower)
3. **Choose your preferred seat** from the dropdown
4. **Click "Add Booking Process"**
5. **Watch your process** move through the priority queues
6. **Click "Pay Now"** when your process reaches the payment terminal
7. **Enjoy the confirmation popups** for payment and seat booking!

## 🏗️ Project Structure

```
ticket-booking-scheduler/
├── app.py                 # Main application (Flask server)
├── requirements.txt       # Python dependencies
├── templates/
│   └── index.html        # Web interface
├── ticket_booking.db     # SQLite database (auto-created)
└── README.md            # This file
```

## 🔧 Technical Details

- **Backend:** Flask (Python)
- **Database:** SQLite (file-based, no setup required)
- **Frontend:** HTML, CSS, JavaScript
- **Scheduling:** Priority-based with preemptive VIP scheduling
- **Concurrency:** Thread-safe with single global lock
- **Real-time:** 2-second polling for live updates

## 🎯 Key Components

### Priority Queues
- **VIP Queue** - Highest priority, can preempt other processes
- **Normal Queue** - Standard priority processing
- **Lower Queue** - Lowest priority, processed last

### Seat Management
- **Real-time availability** checking
- **Conflict prevention** between users
- **Visual indicators** for seat status
- **Manual refresh** option

### Payment Processing
- **Critical section** protection with semaphores
- **Thread-safe** database operations
- **Automatic scheduling** after payment completion

## 🛠️ Development

### Running in Development Mode
The application runs with debug mode enabled by default, providing:
- Auto-reload on code changes
- Detailed error messages
- Console logging

### Database
- SQLite database is automatically created on first run
- Contains 4 sample seats (101, 102, 103, 104)
- All data is stored in `ticket_booking.db`

## 📱 Browser Compatibility

- ✅ Chrome
- ✅ Firefox
- ✅ Edge
- ✅ Safari

## 🎉 Features in Action

- **Seat Selection:** Dropdown with real-time availability
- **Queue Visualization:** See processes move through priority queues
- **Payment Terminal:** Interactive payment processing
- **System Logs:** Real-time activity monitoring
- **Confirmation Popups:** Success feedback for user actions

## 🔒 Security & Performance

- **Thread Safety:** Single global lock ensures thread safety
- **Input Validation:** Server-side validation for all inputs
- **Error Handling:** Comprehensive error handling and user feedback
- **Resource Synchronization:** All shared resources are properly synchronized

---

**Enjoy your ticket booking experience!** 🎫✨
