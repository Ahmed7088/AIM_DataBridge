import sys
import os
import hashlib
import time
import threading
from pathlib import Path
from urllib.parse import urlparse
import base64
import json
import xml.etree.ElementTree as ET
import re
from PyQt5.QtCore import QTimer
import psutil
from datetime import datetime
from pathlib import Path
from PyQt5.QtNetwork import QLocalSocket





import requests
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QTabWidget, QWidget, QFormLayout,
    QLineEdit, QPushButton, QFileDialog, QTreeView, QTableWidget,
    QTableWidgetItem, QTextEdit, QProgressBar,
    QLabel, QVBoxLayout, QHBoxLayout, QGroupBox, QMessageBox, QSplitter,
    QComboBox, QListWidget,QScrollArea,QCheckBox,QMenu,QHeaderView,QDialog, QDialogButtonBox,QListWidgetItem
)
from PyQt5.QtCore import Qt, pyqtSignal, QObject
from PyQt5.QtGui import QFont, QIcon
from PyQt5.QtWidgets import QFileSystemModel
from watchdog.observers import Observer
from watchdog.events import FileSystemEventHandler
from PyQt5.QtWidgets import QCompleter
from PyQt5.QtCore import QStringListModel
from PyQt5.QtGui import QFont, QIcon, QIntValidator


CONFIG_FILE = 'filetransfer_config.json'
GC_RUN_TRACKER_FILE = 'gc_run_tracker.json'
SENT_FILES_FILE = "sent_files.json"



# --- File Watcher with Stability Check ---
class FileTriggerHandler(FileSystemEventHandler):
    def __init__(self, patterns, callback, delay=2000, superid=None):
        super().__init__()
        self.patterns = patterns
        self.callback = callback
        self.delay = delay
        self.processing_files = set()

    def on_created(self, event):
        path = Path(event.src_path)
        if any(path.match(p) for p in self.patterns) and path not in self.processing_files:
            self.processing_files.add(path)
            def check():
                try:
                    s1 = path.stat().st_size
                    time.sleep(1)
                    s2 = path.stat().st_size
                except Exception:
                    self.processing_files.discard(path)
                    return
                if s1 == s2:
                    self.callback(path)
                else:
                    threading.Timer(self.delay/1000, check).start()
            threading.Timer(self.delay/1000, check).start()

# --- Transfer Engine ---
class TransferEngine(QObject):
    transfer_started = pyqtSignal(str)
    transfer_progress = pyqtSignal(str, int)
    transfer_finished = pyqtSignal(str)
    transfer_failed = pyqtSignal(str, str,str)
    gc_run_changed = pyqtSignal(int)  # NEW: notify UI about run count


    def __init__(self):
        super().__init__()
        self.queue = []
        self._running = False
        self.base_url = None
        self.api_url = None
        self.api_key = None
        self.already_uploaded = set()


    def enqueue(self, filepath: Path):
        # if filepath.name in self.already_uploaded:
        #     self.window._log(f"Skipping already uploaded file: {filepath.name}")
        #     return
        filename = filepath.name
        current_name = getattr(self.window, 'current_experiment', None)

        norm1 = self.normalize_filename(filename)
        norm2 = self.normalize_filename(current_name)

        if norm1 != norm2:
            self.window._log(f"Skipping file: SuperiID {current_name} does not match file name: {filepath.name}")
            return

        if filepath not in self.queue:
            self.queue.append(filepath)
            if not self._running:
                self._start()

    def _start(self):
        self._running = True
        threading.Thread(target=self._process, daemon=True).start()

    def _process(self):
        while self.queue:
            fp = self.queue.pop(0)
            message = ""
            try:
                message = self._upload(fp)
                self.transfer_finished.emit(str(fp))
            except Exception as e:
                self.transfer_failed.emit(str(fp), str(e),str(message))
        self._running = False

    # inside TransferEngine._upload(self, fp: Path)
    def _upload(self, fp: Path):
        original_name = fp.name
        # Skip if this is already a renamed file
        experiment_name = getattr(self.window, 'current_experiment', None)
        if experiment_name and original_name.startswith(f"{experiment_name}"):
            send_name = original_name
        elif experiment_name:
            send_name = f"{experiment_name}{original_name}"
            self.window._log(f"Using renamed file for upload: {send_name}")
        else:
            send_name = original_name
            self.window._log(f"No experiment selected, using original file: {original_name}")

        self.transfer_started.emit(str(fp))


        if not self.api_url:
            raise ValueError("API URL not set")

        # Progress bar simulation
        size = fp.stat().st_size
        with open(fp, 'rb') as f:
            read = 0
            while chunk := f.read(4096):
                read += len(chunk)
                pct = int(100 * read / size)
                self.transfer_progress.emit(str(fp), pct)

        # Read and encode file in Base64
        with open(fp, 'rb') as f:
            file_content = base64.b64encode(f.read()).decode('utf-8')
        parsed = urlparse(self.api_url.strip())
        base_url = f"{parsed.scheme}://{parsed.netloc}"
        f_eis = False
        if original_name.endswith(".mpt"):
            url = base_url + "/rest/filemanagement/v1/ElectroChemicalDiagnosticFiles"            
            f_eis = True
        else:
            url = base_url + "/rest/filemanagement/v1/Files"
        
        payload = {
            "SuperID": experiment_name.strip("#"),
            "fileName": send_name,
            "fileContent": file_content
        }
        headers = {'Content-Type': 'application/json'}
        tok = self.api_key or getattr(self.window, '_api_token', None)
        if tok:
            headers['Token'] = tok
            headers['Authorization'] = f"Bearer {tok}"   # keep if your backend accepts Bearer
        

        resp = requests.post(url, json=payload, headers=headers)
        resp_json = resp.json() 
        try:            
            self.window._log(f"Upload response: {resp.status_code} Reason: {resp_json['message']}")
            self.window._pending_server_message = {"message": resp_json.get('message', ''), "code": resp.status_code}
            if resp.ok or '400' in str(resp.status_code) :        
                if f_eis:
                    #QTimer.singleShot(2 * 60 * 1000, lambda: self._send_step_status(is_dc=False, is_gc=False, is_lsv = False, is_eis=True))
                    self._send_step_status(is_dc=False, is_gc=False, is_lsv = False, is_eis=True)            
        except Exception as e:
            self.window._log(f"Upload error: {resp_json['code']} Reason: {resp_json['message']}")
            raise

        if not resp.ok:
            raise Exception(f"HTTP {resp.status_code}")
        
        self.already_uploaded.add(fp.name)


        # --- GC logic: set run from filename when both FID+TCD of same run exist ---
        if fp.suffix.lower() == '.pdf':
            ftype, dpart, run_num = self._extract_gc_run_parts(fp.name)
            if ftype and dpart is not None and run_num is not None:
                # Track seen pairs per run-key
                run_key = f"{dpart}-{run_num:02d}"
                if not hasattr(self.window, "_gc_seen_pairs"):
                    self.window._gc_seen_pairs = {}  # {run_key: set(['FID','TCD'])}

                seen = self.window._gc_seen_pairs.setdefault(run_key, set())
                seen.add(ftype)

                self.window._log(f"GC file received: {ftype} for run {run_num} ({run_key})")

                if seen.issuperset({"FID", "TCD"}):
                    # We have both for this run -> set counter to the run parsed from the filename
                    self.window._gc_file_counter = run_num
                    sid = getattr(self.window, "current_superid", None)
                    if sid:
                        self.window.gc_run_tracker[sid] = run_num
                        self.window._save_gc_tracker()

                    self.window._log(f"GC run set from filename to {run_num} (completed pair {run_key})")
                    self.gc_run_changed.emit(run_num)

        return resp_json['message']


    def _send_step_status(self, is_dc: bool, is_gc: bool, is_lsv: bool, is_eis: bool):
        """
        Send a single JSON payload with the given DC/GC completion flags.
        """
        parsed = urlparse(self.api_url.strip())
        base_url = f"{parsed.scheme}://{parsed.netloc}"
        url = base_url + "/rest/filemanagement/v1/Test/StepsStatus"
        if not url:
            self.window._log("No URL")
            return
        experiment_name = getattr(self.window, 'current_experiment', None)
        payload = {
            "IsDCStepCompleted": is_dc,
            "IsGCStepCompleted": is_gc,
            "IsLSVStepCompleted": is_lsv,
            "IsEISStepCompleted": is_eis,
            "SuperID":            experiment_name.strip("#"),
            "IsSynced":           True
        }
        headers = {'Content-Type': 'application/json', 'Accept': 'application/json'}
        tok = self.api_key or getattr(self.window, '_api_token', None)
        if tok:
            headers['Token'] = tok
            headers['Authorization'] = f"Bearer {tok}"
        super_id = experiment_name.strip("#")
        try:
            r = requests.post(url, data=json.dumps(payload), headers=headers, timeout=10)
            r.raise_for_status()
            self.window._log(
                f"Step status sent: DC={is_dc} GC={is_gc}  LSV={is_lsv} EIS={is_eis} SID={super_id}"
            )
        except Exception as e:
            self.window._log("Step status failed")
            print("Error sending step status:", e)


    def normalize_filename(self, filename):
        """
        Extracts and normalizes the core identifier from a filename by:
        1. Removing metadata (e.g., GC_TCD-20250714-02.pdf)
        2. Standardizing leading zeros and hyphen/symbol formats.
        """
        # Remove file extension and metadata (anything after last hyphen followed by digits)
        try:
            # 1. Remove unwanted symbols (keep letters, digits, dashes, and underscores)
            cleaned = re.sub(r'[^a-zA-Z0-9_-]', ' ', filename.split('.')[0])  # remove extension, clean unwanted

            # 2. Normalize spacing and collapse to single string
            cleaned = ' '.join(cleaned.split())  # removes extra spaces

            # 3. Split into segments by - or _
            segments = re.split(r'[-_]', cleaned.upper())  # make uppercase before split
        except Exception as e:
            self.window._log(f"Error splitting filename: {e}")
            return None

        normalized_segments = []
        for seg in segments:
            # Handle concatenated parts like "E023M01" -> ["E023", "M01"]
            if re.match(r'^[A-Za-z]+\d+[A-Za-z]+\d+$', seg):
                split_seg = re.findall(r'([A-Za-z]+\d+)', seg)
                normalized_segments.extend(split_seg)
            else:
                normalized_segments.append(seg)

        pem_segments = []
        for seg in normalized_segments:
            seg = seg.strip().upper()
            match = re.match(r'^[PEM](\d+)$', seg)  # Allow any number of digits
            if match:
                letter = seg[0]
                number = match.group(1).lstrip('0') or '0'  # Remove leading zeros safely
                pem_segments.append(f"{letter}{number}")
        
        
        # Normalize each segment (remove leading zeros after letters)
        normalized = []
        for seg in pem_segments:
            # Split letters and numbers (e.g., "P0014" -> ["P", "0014"])
            parts = re.match(r'^([A-Za-z]+)(\d+)$', seg)
            if parts:
                letter_part = parts.group(1)
                number_part = parts.group(2).lstrip('0') or '0'  # Preserve '0' if all zeros
                normalized.append(f"{letter_part}{number_part}")
            else:
                normalized.append(seg)
        
        return "-".join(normalized).upper()

    def _extract_gc_run_parts(self, name: str):
        """
        Returns (file_type, date_part, run_num_int) from GC filename like:
        O003-P9999-E9999-M0312-GC_TCD-20250714-05.pdf
        -> ('TCD', '20250714', 5)
        """
        m = re.search(r'GC_(FID|TCD)-(\d{8})-(\d+)', name, re.IGNORECASE)
        if not m:
            return None, None, None
        file_type = m.group(1).upper()
        date_part = m.group(2)
        run_num = int(m.group(3).lstrip('0') or '0')
        return file_type, date_part, run_num






# --- Main Application ---
class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        # Track GC runs
        self.gc_run_count = 0
        self.setWindowTitle("IMS Data Bridge")
        self.setWindowIcon(QIcon.fromTheme("folder-network"))
        self.resize(1200, 800)
        
        self.gc_run_tracker = self._load_gc_tracker()
        self._gc_deleted_tracker = {}

        self.previous_synced_superid = None
        self._runs_edit_mode = False
        self._api_token = ""

        self.engine = TransferEngine()
        # Store reference to main window in engine for callbacks
        self.engine.window = self
        self.engine.transfer_started.connect(self._on_start)
        self.engine.transfer_progress.connect(self._on_progress)
        self.engine.transfer_finished.connect(self._on_finish)
        self.engine.transfer_failed.connect(self._on_fail)
        self.engine.gc_run_changed.connect(self._on_gc_run_changed)  # NEW

        self.observer = Observer()
        self.config = self._load_config()
        
        # Track file transfer status for each instrument
        self.transfer_status = {
            "PowerSupply": {"sent": set(), "in_progress": set()},
            "PeakSimple GC": {"sent": set(), "in_progress": set()},
            "EC-Lab PStat": {"sent": set(), "in_progress": set()}
        }

        self.process_status = {
            "PowerSupply": {"exe": "", "start_time": None},
            "PeakSimple GC": {"exe": "", "start_time": None},
            "EC-Lab PStat": {"exe": "", "start_time": None},
        }
        self._start_process_monitor()


        font = QFont('Segoe UI', 10)
        self.setFont(font)

        self._build_ui()
        self._apply_styles()
        self.btn.setChecked(True)
        self._toggle(True)

                # --- Local socket to sync with server ---
        self.socket = QLocalSocket(self)
        self.socket.connected.connect(lambda: self._log("🔗 Connected to sync server"))
        self.socket.errorOccurred.connect(lambda e: self._log(f"⚠️ Socket error: {e}"))
        self.socket.readyRead.connect(self._on_server_message)

        # Try to connect
        self.socket.connectToServer("KeithleyServer")  # name must match server.listen("KeithleyServer")


    def _build_ui(self):
        splitter = QSplitter(Qt.Horizontal)

        # Explorer
        ex = QWidget()
        el = QVBoxLayout(ex)
        el.setContentsMargins(5,5,5,5)
        el.addWidget(QLabel("📂 File Explorer"))
        model = QFileSystemModel()
        model.setRootPath(str(Path.home()))
        tv = QTreeView()
        tv.setModel(model)
        tv.setHeaderHidden(True)
        tv.setColumnHidden(1, True)
        tv.setColumnHidden(2, True)
        tv.setColumnHidden(3, True)
        el.addWidget(tv)
        splitter.addWidget(ex)
        
        tv.setContextMenuPolicy(Qt.CustomContextMenu)
        tv.customContextMenuRequested.connect(self._on_explorer_context_menu)
        self.explorer_tree = tv  # store reference
        self.explorer_model = model


        # Create a scroll area for the right panel
        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll_content = QWidget()
        scroll.setWidget(scroll_content)
        
        # Main layout for the scrollable content
        scroll_layout = QVBoxLayout(scroll_content)
        
        # Tabs
        tabs = QTabWidget()
        tabs.addTab(self._transfer_tab(), "📁 Transfer")
        self.log = QTextEdit()
        self.log.setReadOnly(True)
        tabs.addTab(self.log, "📜 Logs")
        
        # Add tabs to scroll layout
        scroll_layout.addWidget(tabs)
        
        # Set the scroll area as the central widget
        splitter.addWidget(scroll)
        splitter.setStretchFactor(1, 3)
        self.setCentralWidget(splitter)
        
        # Set minimum widths for better layout
        ex.setMinimumWidth(250)
        scroll.setMinimumWidth(600)

        # Restore EXE and directory paths from config
        for inst in ["PowerSupply", "PeakSimple_GC", "EC-Lab_PStat"]:
            exe_field = getattr(self, f"{inst}_exe", None)
            if exe_field:
                exe_path = self.config.get(f"{inst}_exe_path", "")
                if exe_path:
                    exe_field.setText(exe_path)

            dir_field = getattr(self, f"{inst}_dir", None)
            if dir_field:
                dir_path = self.config.get(f"{inst}_dir_path", "")
                if dir_path:
                    dir_field.setText(dir_path)

    def _load_config(self):
        if os.path.exists(CONFIG_FILE):
            try:
                with open(CONFIG_FILE, 'r') as f:
                    return json.load(f)
            except Exception:
                pass
        return {}
    
    def _save_config(self):
        try:
            with open(CONFIG_FILE, 'w') as f:
                json.dump(self.config, f, indent=2)
        except Exception as e:
            self._log(f"Error saving config: {e}")

    def _transfer_tab(self):
        w = QWidget()
        ly = QVBoxLayout(w)
        ly.setSpacing(15)
        
                # Run counter for GC files
        self.gc_run_number = 1

        # API URL Group with "New Window" button
        grp = QGroupBox("API Endpoint")
        gf = grp.font()
        gf.setBold(True)
        grp.setFont(gf)

        api_layout = QHBoxLayout()
        self.api_url = QLineEdit(os.environ.get("SORAFUEL_API_URL", "http://127.0.0.1:8000/"))
        api_layout.addWidget(self.api_url)

        self.token_btn = QPushButton("🔑 Update Token")
        self.token_btn.setToolTip("Update the API token (hidden)")
        self.token_btn.clicked.connect(self._open_token_dialog)
        api_layout.addWidget(self.token_btn)


        self.new_window_btn = QPushButton("🪟 New Experiment")
        self.new_window_btn.setObjectName("NewWindowButton")
        self.new_window_btn.setToolTip("Open another IMS Data Bridge window")
        self.new_window_btn.clicked.connect(self._launch_new_window)
        api_layout.addWidget(self.new_window_btn)

        api_form = QFormLayout()
        api_form.addRow("Endpoint URL:", api_layout)
        grp.setLayout(api_form)
        ly.addWidget(grp)


        # Experiment Selection and Sync
        hb = QHBoxLayout()
        
        # Load Values button
        self.load_btn = QPushButton("Load Experiments")
        self.load_btn.clicked.connect(self._load_values)
        
        self.load_btn.setProperty("loadExpButton", True)
        
        # Experiment dropdown (searchable)
        self.fields = QComboBox()
        self.fields.setEditable(True)  # allow typing
        self.fields.currentIndexChanged.connect(self._sync_experiment)

        # Completer that matches anywhere in the text
        self._experiments_model = QStringListModel([], self)
        self._experiments_completer = QCompleter(self._experiments_model, self.fields)
        self._experiments_completer.setCaseSensitivity(Qt.CaseInsensitive)
        self._experiments_completer.setFilterMode(Qt.MatchContains)
        self.fields.setCompleter(self._experiments_completer)
        self.fields.lineEdit().setPlaceholderText("Type to search SuperID…")
        self.fields.lineEdit().returnPressed.connect(self._on_fields_return_pressed)


        
        # Sync button
        self.sync_btn = QPushButton("🔗 Sync")
        self.sync_btn.setProperty("syncButton", True)
        self.sync_btn.setEnabled(False)
        self.sync_btn.clicked.connect(self._sync_experiment)
        
        # Status label
        self.sync_status = QLabel("Not synced with any experiment")
        
        hb.addWidget(self.load_btn)
        hb.addWidget(QLabel("Experiment:"))
        hb.addWidget(self.fields, 1)  # Allow combobox to expand
        hb.addWidget(self.sync_btn)
        hb.addWidget(self.sync_status)
        ly.addLayout(hb)
        
        # Track current experiment
        self.current_experiment = None

        # Equipment Buttons and EXE Selection - in columns
        equipment_columns = QHBoxLayout()
        
        for eq_name in ["PowerSupply", "PeakSimple GC", "EC-Lab PStat"]:
            # Create a group box for each equipment
            group = QGroupBox(eq_name)
            group.setFont(gf)
            group_layout = QVBoxLayout()
            
            # EXE path selection
            exe_layout = QHBoxLayout()
            exe_edit = QLineEdit()
            exe_edit.setPlaceholderText(f"{eq_name} EXE path")
            exe_btn = QPushButton("...")
            exe_btn.setProperty('equipment', eq_name)
            exe_btn.setFixedWidth(30)
            exe_btn.clicked.connect(self._select_exe)
            
            exe_layout.addWidget(QLabel("EXE:"))
            exe_layout.addWidget(exe_edit, 1)  # Allow the line edit to expand
            exe_layout.addWidget(exe_btn)
            
            # Open button
            open_btn = QPushButton(f"Launch {eq_name}")
            open_btn.setProperty('equipment', eq_name)
            open_btn.setProperty('launchButton', True)  
            open_btn.clicked.connect(self._open_equipment)
            
            # Status + Runtime in one row
            status_row = QHBoxLayout()

            # Running status label
            proc_label = QLabel("🟢 Not Running")
            proc_label.setObjectName(f"{eq_name.replace(' ','_')}_status")
            status_row.addWidget(proc_label)

            # Runtime label
            runtime_label = QLabel("⏱️ Runtime: 00:00:00")
            runtime_label.setObjectName(f"{eq_name.replace(' ','_')}_runtime")
            status_row.addWidget(runtime_label)

            # Store references for updates
            setattr(self, f"{eq_name.replace(' ', '_')}_status_label", proc_label)
            setattr(self, f"{eq_name.replace(' ', '_')}_runtime_label", runtime_label)

            # Add widgets to group
            group_layout.addLayout(exe_layout)
            group_layout.addWidget(open_btn)
            # Add both to group layout
            group_layout.addLayout(status_row)
            
            # Add instrument-specific controls
            if eq_name == "PeakSimple GC":
                # Add any GC-specific controls here
                pass
            elif eq_name == "PowerSupply":
                # Add any PowerSupply-specific controls here
                pass
            elif eq_name == "EC-Lab PStat":
                # Add any PStat-specific controls here
                pass
                
            # Add stretch to push everything to the top
            group_layout.addStretch()
            group.setLayout(group_layout)
            
            # Add group to columns
            equipment_columns.addWidget(group)
            
            # Store references
            setattr(self, f"{eq_name.replace(' ','_')}_exe", exe_edit)
        
        # Add equipment columns to the main layout
        ly.addLayout(equipment_columns)
        # Checkbox and experiment status banner in a row
        checkbox_banner_row = QHBoxLayout()

        # Directory sync checkbox
        self.sync_dirs_checkbox = QCheckBox("📁 Use same directory for all instruments")
        self.sync_dirs_checkbox.setToolTip("If checked, setting directory for one instrument will apply to all")
        self.sync_dirs_checkbox.setChecked(self.config.get('sync_dirs_enabled', True))
        checkbox_banner_row.addWidget(self.sync_dirs_checkbox)

        # Spacer
        checkbox_banner_row.addStretch(1)

        # Experiment status banner
        self.experiment_status_banner = QLabel("🧪 Status: Waiting for files to be transferred")
        self.experiment_status_banner.setObjectName("ExperimentStatusBanner")
        self.experiment_status_banner.setStyleSheet("""
                        background-color: #eeeeee;
                        color: #555;
                        font-weight: bold;
                        padding: 6px 10px;
                        border-radius: 4px;
                    """)
        checkbox_banner_row.addWidget(self.experiment_status_banner)

        # Add the layout to the main layout
        ly.addLayout(checkbox_banner_row)



        # Create a container for the transfer status groups
        transfer_status_container = QHBoxLayout()
        
        # Instruments with Transfer Status - in three columns
        for title, default_pat  in [("PowerSupply", "*.csv"), ("PeakSimple GC", "*.pdf"), ("EC-Lab PStat", "*.mpt")]:
            # Create group box for each instrument
            group = QGroupBox(title)
            group.setFont(gf)
            group_layout = QVBoxLayout()
            
            # Directory selection
            dir_layout = QHBoxLayout()
            dir_edit = QLineEdit(os.getcwd())
            dir_edit.editingFinished.connect(self._on_dir_changed)
            browse_btn = QPushButton("Browse...")
            browse_btn.setProperty('browseButton', True)  
            browse_btn.clicked.connect(lambda _, e=dir_edit: self._choose(e))
            dir_layout.addWidget(QLabel("Dir:"))
            dir_layout.addWidget(dir_edit, 1)  # Allow the line edit to expand
            dir_layout.addWidget(browse_btn)
            
            # Filter
            filter_layout = QHBoxLayout()
            filter_edit = QLineEdit(default_pat )
            filter_edit.textChanged.connect(self._on_filter_changed)
            filter_edit.setReadOnly(False)  # Allow user to change extension
            filter_edit.setObjectName(f"{title.replace(' ', '_')}_pat")
            filter_layout.addWidget(QLabel("Filter:"))
            filter_layout.addWidget(filter_edit, 1)  # Allow the line edit to expand

             #Add a button to reset to defaults
            reset_btn = QPushButton("↺")
            reset_btn.setFixedWidth(30)
            reset_btn.setToolTip("Reset to default filter")
            reset_btn.clicked.connect(lambda _, e=filter_edit, d=default_pat: e.setText(d))
            filter_layout.addWidget(reset_btn)
            
            # Status display
            status_label = QLabel("No files transferred")
            status_label.setObjectName("StatusLabel")
            status_label.setWordWrap(True)

            # Status display
            runs_label = QLabel("No Runs ")
            runs_label.setObjectName("RunsLabel")
            runs_label.setWordWrap(True)
            
            # File list
            file_list = QListWidget()
            if title == "PeakSimple GC":
                file_list.setMaximumHeight(120)
            else:
                file_list.setMaximumHeight(150)
            file_list.setContextMenuPolicy(Qt.CustomContextMenu)
            file_list.customContextMenuRequested.connect(self._show_file_context_menu)
            
            # Add all widgets to group layout
            group_layout.addLayout(dir_layout)
            group_layout.addLayout(filter_layout)      
            if title == "PeakSimple GC":
                # --- Runs editor row (textbox + single toggle button) ---
                runs_edit_row = QHBoxLayout()

                runs_edit = QLineEdit()
                runs_edit.setValidator(QIntValidator(0, 10**9, self))  # non-negative int
                runs_edit.setReadOnly(True)
                runs_edit.setFixedWidth(120)
                runs_edit.setText(str(getattr(self, "_gc_file_counter", 0)))

                toggle_btn = QPushButton("Edit")   # will switch between Edit <-> Save
                toggle_btn.clicked.connect(self._on_runs_toggle_clicked)

                runs_edit_row.addWidget(QLabel("Runs:"))
                runs_edit_row.addWidget(runs_edit)
                runs_edit_row.addWidget(toggle_btn)
                runs_edit_row.addStretch()

                group_layout.addLayout(runs_edit_row)

                # Keep references
                setattr(self, "PeakSimple_GC_runs_edit", runs_edit)
                setattr(self, "PeakSimple_GC_runs_toggle_btn", toggle_btn)

            group_layout.addWidget(status_label)

            group_layout.addWidget(QLabel("Recent files:"))
            group_layout.addWidget(file_list)
            
            # Add stretch to push everything to the top
            group_layout.addStretch()
            
            group.setLayout(group_layout)
            
            # Add group to container
            transfer_status_container.addWidget(group)
            
            # Store references
            setattr(self, f"{title.replace(' ','_')}_dir", dir_edit)
            setattr(self, f"{title.replace(' ','_')}_pat", filter_edit)
            setattr(self, f"{title.replace(' ','_')}_status", status_label)
            if title == "PeakSimple GC":
                setattr(self, f"{title.replace(' ','_')}_runs", runs_label)
            setattr(self, f"{title.replace(' ','_')}_file_list", file_list)
        
        # Add the transfer status container to the main layout
        ly.addLayout(transfer_status_container)



        # Monitor Toggle
        self.btn = QPushButton("Start Monitoring")
        self.btn.setCheckable(True)
        self.btn.clicked.connect(self._toggle)
        ly.addWidget(self.btn)


        # Horizontal splitter for table and log copy
        table_log_split = QSplitter(Qt.Horizontal)

        # Status Table
        self.tbl = QTableWidget(0, 2)
        self.tbl.setHorizontalHeaderLabels(["File", "Progress %"])
        header = self.tbl.horizontalHeader()
        header.setStretchLastSection(False)  # Don't stretch only last column
        header.setSectionResizeMode(0, QHeaderView.Stretch)
        header.setSectionResizeMode(1, QHeaderView.Stretch)

        # Copy of logs
        self.log_copy = QTextEdit()
        self.log_copy.setReadOnly(True)
        self.log_copy.setPlaceholderText("Log copy view")
        
        # Add both to the splitter
        table_log_split.addWidget(self.tbl)
        table_log_split.addWidget(self.log_copy)
        table_log_split.setStretchFactor(0, 1)
        table_log_split.setStretchFactor(1, 1)

        # Add splitter to layout
        ly.addWidget(table_log_split)

        return w

    def _on_runs_toggle_clicked(self):
        runs_edit = getattr(self, "PeakSimple_GC_runs_edit", None)
        toggle_btn = getattr(self, "PeakSimple_GC_runs_toggle_btn", None)
        runs_label = getattr(self, "PeakSimple_GC_runs", None)

        if not runs_edit or not toggle_btn:
            return

        # --- Switch to EDIT mode ---
        if not getattr(self, "_runs_edit_mode", False):
            if not getattr(self, "current_superid", None):
                QMessageBox.information(self, "Select Experiment", "Please select/sync an experiment first.")
                return
            runs_edit.setText(str(getattr(self, "_gc_file_counter", 0)))
            runs_edit.setReadOnly(False)
            runs_edit.setFocus()
            runs_edit.selectAll()
            toggle_btn.setText("Save")
            self._runs_edit_mode = True
            return

        # --- SAVE mode: validate, persist, lock back ---
        text = runs_edit.text().strip()
        if text == "":
            QMessageBox.warning(self, "Invalid value", "Runs cannot be empty.")
            return
        try:
            value = int(text)
        except ValueError:
            QMessageBox.warning(self, "Invalid value", "Runs must be an integer.")
            return
        if value < 0:
            QMessageBox.warning(self, "Invalid value", "Runs cannot be negative.")
            return

        # Update in-memory counter
        self._gc_file_counter = value

        # Persist per SuperID
        sid = getattr(self, "current_superid", None)  # plain SuperID (no '#')
        if sid:
            self.gc_run_tracker[sid] = value
            self._save_gc_tracker()

        # Reflect in UI label
        if runs_label:
            runs_label.setText(f"GC Run: {value} completed")

        # Lock editing back
        runs_edit.setReadOnly(True)
        toggle_btn.setText("Edit")
        self._runs_edit_mode = False

        self._log(f"✏️ GC runs manually set to {value} for SID {sid or '-'}")


    def _on_dir_changed(self):
        if self.btn.isChecked():
            self.btn.setChecked(False)
            self._toggle(False)  # Properly stop
        
        # Restart monitoring
        self.btn.setChecked(True)
        self._toggle(True)


    def _on_filter_changed(self):
        if self.btn.isChecked():
            self.btn.setChecked(False)
            self._toggle(False)  # Properly stop
        
        # Restart monitoring
        self.btn.setChecked(True)
        self._toggle(True)

    def _apply_styles(self):
        self.setStyleSheet("""
            QWidget {
                font-family: 'Segoe UI', sans-serif;
                font-size: 10.5pt;
                background-color: #f5f7fa;
                color: #333;
            }

            QGroupBox {
                border: 1px solid #c4c4c4;
                border-radius: 8px;
                margin-top: 20px;
                background-color: #ffffff;
            }

            QGroupBox::title {
                subcontrol-origin: margin;
                subcontrol-position: top left;
                padding: 0 8px;
                background-color: #4a90e2;
                color: white;
                border-top-left-radius: 5px;
                border-top-right-radius: 5px;
            }

            QPushButton {
                background-color: #17a2b8;  /* default for unspecified buttons */
                color: white;
                border: none;
                padding: 8px 12px;
                border-radius: 6px;
                font-weight: bold;
            }

            QPushButton:hover {
                background-color: #138496;
            }

            QPushButton:checked {
                background-color: #d9534f;
                color: white;
            }

            /* Launch Buttons */
            QPushButton[launchButton="true"] {
                background-color: #17a2b8;  /* cyan-blue */
            }
            QPushButton[launchButton="true"]:hover {
                background-color: #138496;
            }

            /* Browse Buttons */
            QPushButton[browseButton="true"] {
                background-color: #17a2b8;  /* cyan-blue */
            }
            QPushButton[browseButton="true"]:hover {
                background-color: #138496;
            }

            /* Browse Buttons */
            QPushButton[loadExpButton="true"] {
                background-color: #17a2b8;  /* cyan-blue */
            }
            QPushButton[loadExpButton="true"]:hover {
                background-color: #138496;
            }
    
            QPushButton[syncButton="true"] {
                background-color: #17a2b8;  /* cyan-blue */
            }
            QPushButton[syncButton="true"]:hover {
                background-color: #138496;
            }

            /* New Window Button */
            QPushButton#NewWindowButton {
                background-color: #6f42c1;  /* purple */
            }
            QPushButton#NewWindowButton:hover {
                background-color: #5a32a3;
            }

            QLineEdit {
                border: 1px solid #ccc;
                padding: 6px;
                border-radius: 4px;
                background-color: #ffffff;
            }

            QLineEdit:focus {
                border: 1px solid #4a90e2;
                background-color: #e6f2ff;
            }

            QLabel {
                color: #333;
            }

            QListWidget {
                background-color: #ffffff;
                border: 1px solid #ccc;
                border-radius: 5px;
            }

            QTextEdit {
                background-color: #ffffff;
                border: 1px solid #ccc;
                border-radius: 6px;
                padding: 6px;
            }

            QTableWidget {
                background-color: #ffffff;
                border: 1px solid #ccc;
                border-radius: 6px;
            }

            QHeaderView::section {
                background-color: #4a90e2;
                color: white;
                padding: 4px;
                border: 1px solid #ccc;
            }

            QProgressBar {
                border: 1px solid #bbb;
                border-radius: 6px;
                text-align: center;
                background-color: #e0e0e0;
            }

            QProgressBar::chunk {
                background-color: #4caf50;
                border-radius: 6px;
            }

            QComboBox {
                padding: 6px;
                border-radius: 4px;
                border: 1px solid #ccc;
                background-color: white;
            }

            QScrollArea {
                border: none;
            }

            QTreeView {
                background-color: #ffffff;
                border: 1px solid #ccc;
            }
            
            QLabel#RunsLabel {
                color: #1f8a70;          /* greenish */
                font-weight: bold;
            }

            QLabel#StatusLabel {
                color: #910ff7;          /* deep orange */
                font-weight: bold;
                font-style: italic;
            }
        """)


    def _load_values(self):
        #start monitoring with loading values
        self.btn.setChecked(True)
        self._toggle(True)

        """Load experiment values from the API, supporting both XML and JSON responses"""
        parsed = urlparse(self.api_url.text().strip())
        self.base_url = f"{parsed.scheme}://{parsed.netloc}"  # "http://127.0.0.1:5000"
        url = self.base_url + "/rest/myservice/v1/MEA/GetSuperID"
        #url = "https://bdcf-203-135-57-223.ngrok-free.app/rest/myservice/v1/MEA/GetSuperID"
        key = None

        # unsync previous SuperID so that it could be visible in next load
        self._post_unsync_status()
        # Prepare headers with content negotiation
        headers = {
            'Accept': 'application/xml, application/json',
            'Accept-Charset': 'utf-8',
        }
        tok = getattr(self, '_api_token', None)
        if tok:
            headers['Token'] = tok
        
        try:
            self.load_btn.setEnabled(False)
            self.load_btn.setText("Loading...")
            
            r = requests.get(url, headers=headers, timeout=10)
            r.raise_for_status()
            
            content_type = r.headers.get('Content-Type', '').lower()
            vals = []
            
            # Handle XML response
            if 'xml' in content_type:
                try:
                    xml_root = ET.fromstring(r.content)
                    for mea in xml_root.findall(".//MEA"):
                        sid = mea.find("SuperID")
                        if sid is not None and sid.text:
                            vals.append(sid.text)
                    self._log(f"Parsed {len(vals)} SuperIDs from XML")
                except ET.ParseError as e:
                    raise ValueError(f"Invalid XML response: {str(e)}")
            
            # Handle JSON response
            elif 'json' in content_type:
                try:
                    data = r.json()
                    # Support different possible JSON structures
                    if isinstance(data, list):
                        vals = [item.get('SuperID') for item in data if item.get('SuperID')]
                    elif isinstance(data, dict):
                        if 'MEAs' in data:  # Nested structure
                            vals = [mea.get('SuperID') for mea in data['MEAs'] if mea.get('SuperID')]
                        elif 'SuperIDs' in data:  # Flat structure
                            vals = data['SuperIDs']
                    self._log(f"Parsed {len(vals)} SuperIDs from JSON")
                except ValueError as e:
                    raise ValueError(f"Invalid JSON response: {str(e)}")
            
            else:
                raise ValueError(f"Unsupported content type: {content_type}")
            
            # Update UI with results
            self.fields.clear()
            self._update_experiments_model(vals)
            if vals:
                self.fields.addItems(vals)
                self._log(f"Loaded {len(vals)} SuperIDs")
                QMessageBox.information(self, "Success", f"Successfully loaded {len(vals)} SuperIDs")
                self.fields.setCurrentIndex(self.fields.count() - 1)
                self._sync_experiment()
                self.sync_btn.setEnabled(True)
                #self._update_sync_status()
                

            else:
                self._log("No SuperIDs found")
                QMessageBox.information(self, "No Data", "No valid SuperID elements found")
                
        except requests.exceptions.RequestException as e:
            QMessageBox.critical(self, "Connection Error", f"Failed to connect to server: {str(e)}")
            self._log(f"Connection error: {e}")

        except ValueError as e:
            QMessageBox.critical(self, "Data Error", f"Failed to parse response: {str(e)}")
            self._log(f"Data parsing error: {e}")
        except Exception as e:
            QMessageBox.critical(self, "Error", f"Unexpected error: {str(e)}")
            self._log(f"Unexpected error: {e}")
        finally:
            self.load_btn.setEnabled(True)
            self.load_btn.setText("Load Experiments")
            #self._update_sync_status()
            
    def _sync_experiment(self):
        current_text = self.fields.currentText()
        if current_text:
            self.current_experiment = current_text + "#"
            superid = current_text.strip()
            self.current_superid = superid

            # Load run count from tracker
            self._gc_file_counter = self.gc_run_tracker.get(superid, 0)
            if hasattr(self, 'PeakSimple_GC_runs'):
                self.PeakSimple_GC_runs.setText(f"GC Run: {self._gc_file_counter} completed")
                # Sync textbox and button state
                runs_edit = getattr(self, "PeakSimple_GC_runs_edit", None)
                toggle_btn = getattr(self, "PeakSimple_GC_runs_toggle_btn", None)
                if runs_edit:
                    runs_edit.setText(str(self._gc_file_counter))
                    runs_edit.setReadOnly(True)
                if toggle_btn:
                    toggle_btn.setText("Edit")
                self._runs_edit_mode = False

            self.sync_status.setText(f"🟢 Synced with experiment: {current_text}")
            self.sync_status.setStyleSheet("color: green; font-weight: bold;")
            self.fields.setStyleSheet("background-color: #eaffea;")  # Light green
            self._log(f"Synced with experiment: {current_text}")
            self._load_file_history(superid)
            #self._post_sync_status()

    def _update_sync_status(self):
        current_text = self.fields.currentText()
        self.sync_btn.setEnabled(bool(current_text))
        if not current_text or current_text != getattr(self, 'current_experiment', None):
            self.sync_status.setText("⚠️ Click Sync to update experiment")
            self.sync_status.setStyleSheet("color: orange; font-weight: bold;")
            self.fields.setStyleSheet("background-color: #fff3e0;")  # Light orange

            
    def _open_equipment(self):
        """Open the selected equipment's EXE file"""
        sender = self.sender()
        if isinstance(sender, QPushButton):
            equipment = sender.property('equipment')
            exe_path = getattr(self, f"{equipment.replace(' ', '_')}_exe").text()
            if exe_path and os.path.exists(exe_path):
                try:
                    os.startfile(exe_path)
                except Exception as e:
                    QMessageBox.warning(self, "Error", f"Could not start {equipment}: {str(e)}")
            else:
                QMessageBox.warning(self, "EXE Not Found", 
                                  f"EXE path not found for {equipment}. Please select the correct EXE file.")
    
    def _select_exe(self):
        sender = self.sender()
        if isinstance(sender, QPushButton):
            equipment = sender.property('equipment')
            default_path = self.config.get(f'{equipment}_exe_dir', os.getcwd())
            file_path, _ = QFileDialog.getOpenFileName(self, f"Select {equipment} EXE", default_path, "Executable files (*.exe);;All files (*.*)")
            if file_path:
                exe_edit = getattr(self, f"{equipment.replace(' ', '_')}_exe")
                exe_edit.setText(file_path)
                self.config[f'{equipment.replace(" ", "_")}_exe_path'] = file_path
                self.config[f'{equipment}_exe_dir'] = os.path.dirname(file_path)
                self._save_config()


    # Removed _select_directory method as per requirements

    def _choose(self, e):
        default_path = self.config.get('last_directory', os.getcwd())
        
        p = QFileDialog.getExistingDirectory(self, "Select Directory", default_path)
        if p:
            e.setText(p)
            self.config['last_directory'] = p
            self.config['sync_dirs_enabled'] = self.sync_dirs_checkbox.isChecked()


            # Save by field name
            for inst in ["PowerSupply", "PeakSimple_GC", "EC-Lab_PStat"]:
                field = getattr(self, f"{inst}_dir", None)
                if field == e:
                    self.config[f"{inst}_dir_path"] = p
                    break

            # Sync to all instruments if checkbox is checked
            if hasattr(self, 'sync_dirs_checkbox') and self.sync_dirs_checkbox.isChecked():
                for inst in ["PowerSupply", "PeakSimple_GC", "EC-Lab_PStat"]:
                    dir_edit = getattr(self, f"{inst}_dir", None)
                    if dir_edit and dir_edit != e:
                        dir_edit.setText(p)
                        self.config[f"{inst}_dir_path"] = p

            self._save_config()
            self._on_dir_changed()


    def _toggle(self, on):
        
        if on:
            self.engine.api_url = self.api_url.text().strip()
            self.engine.api_key = getattr(self, '_api_token', None)
            
            # Stop any existing observers first
            try:
                self.observer.stop()
                self.observer.join()
            except:
                pass
            self.observer = Observer()  # Create new observer
            
            for inst in ["PowerSupply", "PeakSimple_GC", "EC-Lab_PStat"]:
                d = getattr(self, f"{inst}_dir").text()
                pat_text = getattr(self, f"{inst}_pat").text().strip()
                
                # Split and clean patterns
                patterns = [p.strip() for p in pat_text.split(',') if p.strip()]
                if not patterns:  # If empty, use default
                    default_pat = {
                        "PowerSupply": "*.csv",
                        "PeakSimple_GC": "*.pdf",
                        "EC-Lab_PStat": "*.mpt"
                    }.get(inst, "*")
                    patterns = [default_pat]
                    getattr(self, f"{inst}_pat").setText(default_pat)
                
                if d:
                    h = FileTriggerHandler(patterns, self.engine.enqueue)
                    self.observer.schedule(h, d)
                    self._log(f"Watching {d} for {', '.join(patterns)}")
            
            try:
                self.observer.start()
                self.btn.setText("Stop Monitoring")
            except Exception as e:
                self._log(f"Failed to start monitoring: {e}")
                self.btn.setChecked(False)
        else:
            try:
                self.observer.stop()
                self.observer.join()
                self.observer = Observer()  # Reset observer
            except:
                pass
            self.btn.setText("Start Monitoring")
            self._log("Stopped monitoring")

    def _on_start(self, fpath):
        fpath = Path(fpath)
        original_name = fpath.name
        
        # Skip if this is already a renamed file
        if hasattr(self, 'current_experiment') and self.current_experiment:
            if original_name.startswith(f"{self.current_experiment}"):
                return
        
        # Add to table immediately (before renaming attempt)
        r = self.tbl.rowCount()
        self.tbl.insertRow(r)
        self.tbl.setItem(r, 0, QTableWidgetItem(original_name))
        self.tbl.setCellWidget(r, 1, QProgressBar())
        
        # Update in-progress status
        self._update_instrument_status(original_name, "in_progress")
        self.experiment_status_banner.setText("⏳ Status: Experiment Running...")
        self.experiment_status_banner.setStyleSheet("background-color: #fff3cd; color: #856404; font-weight: bold; padding: 6px; border-radius: 4px;")

        
        # Handle renaming if experiment is set
        if hasattr(self, 'current_experiment') and self.current_experiment:
            new_name = f"{self.current_experiment}{original_name}"
            new_path = fpath.with_name(new_name)
            
            # max_attempts = 3
            # for attempt in range(max_attempts):
            #     try:
            #         if fpath.exists():  # Check if file still exists
            #             fpath.replace(new_path)
            #             self._log(f"Renamed {original_name} to {new_name}")
            #             fpath = new_path  # Use new path for upload
            #             break
            #         else:
            #             self._log(f"File disappeared before renaming: {original_name}")
            #             return
            #     except Exception as e:
            #         if attempt == max_attempts - 1:
            #             self._log(f"Warning: Could not rename file after {max_attempts} attempts: {e}")
            #         time.sleep(1)  # Wait before retrying
        
        # Handle GC file pairs
        if fpath.suffix.lower() == '.pdf' and 'PeakSimple GC' in self.transfer_status:
            base_name = fpath.stem
            if base_name.endswith('_1'):
                base_name = base_name[:-2]
                pair_path = fpath.with_name(f"{base_name}_2.pdf")
                if pair_path.exists():
                    self._process_gc_pair(fpath, pair_path)
                    return
            
    def _update_instrument_status(self, fname, status_type):
        """Update status for a file in the appropriate instrument"""
        for inst in self.transfer_status:
            ext = {
                'PowerSupply': '.csv',
                'PeakSimple GC': '.pdf',
                'EC-Lab PStat': '.mpt'
            }.get(inst, '')
            
            if fname.endswith(ext):
                status_label = getattr(self, f"{inst.replace(' ', '_')}_status")
                file_list = getattr(self, f"{inst.replace(' ', '_')}_file_list")
                
                if status_type == "in_progress":
                    self.transfer_status[inst]['in_progress'].add(fname)
                    status_label.setText(f"In progress: {fname}")
                    
                    # Add to file list if not already there
                    existing_items = [file_list.item(i).text() for i in range(file_list.count())]
                    if f"🔄 {fname}" not in existing_items:
                        file_list.insertItem(0, f"🔄 {fname} (Transferring...)")
                        
                elif status_type == "completed":
                    if fname in self.transfer_status[inst]['in_progress']:
                        self.transfer_status[inst]['in_progress'].remove(fname)
                    self.transfer_status[inst]['sent'].add(fname)
                    status_label.setText(f"Last file: {fname}")
                    
                    # Update existing item or add new one
                    updated = False
                    for i in range(file_list.count()):
                        item_text = file_list.item(i).text()
                        if fname in item_text:
                            file_list.takeItem(i)
                            file_list.insertItem(0, f"✅ {fname} (Completed)")
                            updated = True
                            break
                    
                    if not updated:
                        file_list.insertItem(0, f"✅ {fname} (Completed)")
                    
                    # Keep only last 10 files
                    while file_list.count() > 10:
                        file_list.takeItem(file_list.count() - 1)
                
                break

    def _on_progress(self, fpath, pct):
        for i in range(self.tbl.rowCount()):
            if self.tbl.item(i, 0).text() == os.path.basename(fpath):
                self.tbl.cellWidget(i, 1).setValue(pct)
                break

    def _on_finish(self, fpath):
        fpath = Path(fpath)
        fname = fpath.name
        original_name = fname  # fallback in case not renamed

        # If this was a renamed file (i.e., starts with experiment name), restore original name
        if hasattr(self, 'current_experiment') and self.current_experiment:
            prefix = self.current_experiment
            if fname.startswith(prefix):
                # Extract original name by removing the experiment prefix
                original_name = fname[len(prefix):]
                original_path = fpath.with_name(original_name)

                try:
                    # Rename file back to original name
                    if not original_path.exists():
                        fpath.replace(original_path)
                        fpath = original_path  # Update reference
                        self._log(f"✅ Success: {original_name} (uploaded as {fname}, renamed back)")
                    else:
                        self._log(f"✅ Success: {original_name} (uploaded as {fname}, skipped renaming back: file exists)")
                except Exception as e:
                    self._log(f"✅ Success: {original_name} (uploaded as {fname}, but failed to rename back: {e})")
            else:
                self._log(f"✅ Success: {fname}")
        else:
            self._log(f"✅ Success: {fname}")

        # Update instrument status
        self._update_instrument_status(fpath.name, "completed")
        self.experiment_status_banner.setText("✅ Status: File uploaded successfully")
        self.experiment_status_banner.setStyleSheet("background-color: #d4edda; color: #155724; font-weight: bold; padding: 6px; border-radius: 4px;")
        self._record_sent_file(self.current_experiment, fpath.name)   # save to json file



    def _on_fail(self, fpath, err,message):
        self._log(f"❌ Failed: {fpath} ({err} {message})")
        fname = os.path.basename(fpath)
        
        # Update transfer status for the instrument
        for inst in self.transfer_status:
            if fname in self.transfer_status[inst]['in_progress']:
                self.transfer_status[inst]['in_progress'].remove(fname)
                status_label = getattr(self, f"{inst.replace(' ', '_')}_status")
                file_list = getattr(self, f"{inst.replace(' ', '_')}_file_list")
                status_label.setText(f"Failed: {fname}")
                
                # Update the file list
                for i in range(file_list.count()):
                    if fname in file_list.item(i).text():
                        file_list.takeItem(i)
                        break
                file_list.insertItem(0, f"❌ {fname} (Failed: {err[:50]})")
                break
        pending = getattr(self, "_pending_server_message", None)
        msg = ""
        if pending:
            msg = pending["message"] 
        self.experiment_status_banner.setText(f"❌ Status: Upload failed for {fpath}. {msg}")
        self.experiment_status_banner.setStyleSheet("background-color: #f8d7da; color: #721c24; font-weight: bold; padding: 6px; border-radius: 4px;")

    def _show_file_context_menu(self, pos):
        sender = self.sender()
        if not isinstance(sender, QListWidget):
            return

        item = sender.itemAt(pos)
        if not item:
            return
        text = item.text()

        # Extract file name from line like: "✅ myfile.csv (Completed)" or "❌ myfile.csv (Failed)"
        file_name = text.split(" ", 1)[-1].split(" (")[0].strip()


        menu = QMenu()
        resend_action = menu.addAction("🔁 Resend File")
        delete_action = menu.addAction("🗑️ Delete File")
        action = menu.exec_(sender.mapToGlobal(pos))

        # Determine which instrument list triggered it
        for inst in self.transfer_status:
            list_widget = getattr(self, f"{inst.replace(' ', '_')}_file_list", None)
            if list_widget == sender:
                dir_path = getattr(self, f"{inst.replace(' ', '_')}_dir").text()
                file_path = os.path.join(dir_path, file_name)
                break
        else:
            return  # not found

        if action == resend_action:
            self._log(f"🔁 Resending file: {file_name}")
            self.engine.enqueue(Path(file_path))
            sender.takeItem(sender.row(item))
        elif action == delete_action:
            confirm = QMessageBox.question(
                self, "Confirm Delete",
                f"Are you sure you want to delete '{file_name}' from history?",
                QMessageBox.Yes | QMessageBox.No
            )
            if confirm == QMessageBox.Yes:
                superid_with_hash = getattr(self, 'current_experiment', '')  # e.g. "ABC123#"
                self._delete_file_from_history(superid_with_hash, file_name, sender, item)
                
    def _delete_file_from_history(self, superid_with_hash: str, file_name: str, list_widget: QListWidget, item: QListWidgetItem):
        """Remove a single file from SENT_FILES_FILE for the current SuperID, update UI, and adjust GC runs if needed."""
        try:
            sid = (superid_with_hash or "").strip("#")
            if not sid:
                QMessageBox.information(self, "No Experiment", "Please select/sync an experiment first.")
                return

            # Load history
            data = {}
            if os.path.exists(SENT_FILES_FILE):
                with open(SENT_FILES_FILE, "r") as f:
                    data = json.load(f)

            # Remove from list for this SID
            removed = False
            if sid in data and file_name in data[sid]:
                data[sid].remove(file_name)
                removed = True
                with open(SENT_FILES_FILE, "w") as f:
                    json.dump(data, f, indent=2)

            # Update UI list
            if list_widget and item:
                list_widget.takeItem(list_widget.row(item))

            # If this was a GC file, allow run-tracking cleanup (pair-based)
            if file_name.lower().endswith(".pdf"):
                self._handle_gc_run_removal(file_name)

            if removed:
                self._log(f"🗑 Removed '{file_name}' from history for SID {sid}")
            else:
                self._log(f"ℹ️ '{file_name}' was not found in history for SID {sid}")
        except Exception as e:
            self._log(f"❌ Error removing '{file_name}' from history: {e}")

    def _on_explorer_context_menu(self, position):
        index = self.explorer_tree.indexAt(position)
        if not index.isValid():
            return

        path = self.explorer_model.filePath(index)
        if not os.path.isdir(path):
            return  # Only allow folder selection

        menu = QMenu()
        set_dir_action = menu.addAction("📁 Set as directory for all instruments")
        action = menu.exec_(self.explorer_tree.viewport().mapToGlobal(position))

        if action == set_dir_action:
            for inst in ["PowerSupply", "PeakSimple_GC", "EC-Lab_PStat"]:
                dir_edit = getattr(self, f"{inst}_dir", None)
                if dir_edit:
                    dir_edit.setText(path)
                    self.config[f"{inst}_dir_path"] = path
            self.config['last_directory'] = path
            self._save_config()
            self._log(f"📁 Set '{path}' as directory for all instruments")
            self._on_dir_changed()

    def _launch_new_window(self):
        from subprocess import Popen
        python = sys.executable
        script = sys.argv[0]
        try:
            Popen([python, script])
            self._log("🪟 Launched new IMS Data Bridge window.")
        except Exception as e:
            QMessageBox.critical(self, "Error", f"Could not open new window: {e}")

    def _load_gc_tracker(self):
        if os.path.exists(GC_RUN_TRACKER_FILE):
            try:
                with open(GC_RUN_TRACKER_FILE, 'r') as f:
                    return json.load(f)
            except Exception:
                pass
        return {}

    def _save_gc_tracker(self):
        try:
            with open(GC_RUN_TRACKER_FILE, 'w') as f:
                json.dump(self.gc_run_tracker, f, indent=2)
        except Exception as e:
            self._log(f"Error saving GC run tracker: {e}")

    

    def _start_process_monitor(self):
        self.monitor_timer = QTimer()
        self.monitor_timer.setInterval(3000)  # check every 3 seconds
        self.monitor_timer.timeout.connect(self._check_processes)
        self.monitor_timer.start()

    def _check_processes(self):
        running = {
            p.info['exe']: p.info
            for p in psutil.process_iter(['pid', 'name', 'exe', 'create_time'])
            if p.info['exe']
        }

        for inst, info in self.process_status.items():
            exe_field = getattr(self, f"{inst.replace(' ', '_')}_exe", None)
            if exe_field:
                exe_path = exe_field.text().strip()
                exe_path_lower = exe_path.lower()
                found = False

                for exe, proc in running.items():
                    try:
                        if exe and Path(exe).resolve().as_posix() == Path(exe_path).resolve().as_posix():
                            found = True
                            if info['start_time'] is None:
                                info['start_time'] = datetime.fromtimestamp(proc['create_time'])
                            break
                    except Exception:
                        continue

                status_label = getattr(self, f"{inst.replace(' ', '_')}_status_label", None)
                runtime_label = getattr(self, f"{inst.replace(' ', '_')}_runtime_label", None)

                if found:
                    if status_label:
                        status_label.setText("🔴 Running")
                        status_label.setStyleSheet("color: red; font-weight: bold;")
                        
                    if runtime_label and info['start_time']:
                        run_time = datetime.now() - info['start_time']
                        runtime_label.setText(f"⏱️ Runtime: {str(run_time).split('.')[0]}")
                        runtime_label.setStyleSheet("color: red; font-weight: bold;")
                else:
                    if status_label:
                        status_label.setText("🟢 Not Running")
                        status_label.setStyleSheet("color: green; font-weight: bold;")
                        
                    if runtime_label:
                        runtime_label.setText("⏱️ Runtime: 00:00:00")
                        runtime_label.setStyleSheet("color: green; font-weight: bold;")
                    info['start_time'] = None

    def _record_sent_file(self, superid, filename):
        try:
            if not superid:
                return
            sid = superid.strip("#")  # remove "#" if present

            data = {}
            if os.path.exists(SENT_FILES_FILE):
                with open(SENT_FILES_FILE, 'r') as f:
                    data = json.load(f)

            if sid not in data:
                data[sid] = []

            if filename not in data[sid]:
                data[sid].insert(0, filename)  # latest file at top
                data[sid] = data[sid][:10]     # keep only last 10

            with open(SENT_FILES_FILE, 'w') as f:
                json.dump(data, f, indent=2)

        except Exception as e:
            self._log(f"Error tracking sent file: {e}")

    def _load_file_history(self, superid):
        sid = superid.strip("#")
        try:
            if not os.path.exists(SENT_FILES_FILE):
                return
            with open(SENT_FILES_FILE, 'r') as f:
                data = json.load(f)

            files = data.get(sid, [])
            for inst in self.transfer_status:
                file_list = getattr(self, f"{inst.replace(' ','_')}_file_list")
                file_list.clear()
                for fname in files:
                    ext = {
                        'PowerSupply': '.csv',
                        'PeakSimple GC': '.pdf',
                        'EC-Lab PStat': '.mpt'
                    }.get(inst, '')
                    if fname.endswith(ext):
                        file_list.addItem(f"✅ {fname} (Previously sent)")

        except Exception as e:
            self._log(f"Error loading file history: {e}")

    def _post_sync_status(self):
        """Unsync previous SuperID and sync the currently selected SuperID"""
        current_superid = self.fields.currentText().strip()
        if not current_superid:
            self._log("⚠️ No SuperID selected for syncing.")
            return

        try:
            # Prepare endpoint
            parsed = urlparse(self.api_url.text().strip())
            base_url = f"{parsed.scheme}://{parsed.netloc}"
            url = base_url + "/rest/myservice/v1/MEA/MEASync"

            headers = {'Content-Type': 'application/json'}
            tok = getattr(self, '_api_token', None)
            if tok:
                headers['Token'] = tok
                headers['Authorization'] = f"Bearer {tok}"


            self._post_unsync_status()

            # 2️⃣ Sync current SuperID
            sync_payload = {
                "IsDCStepCompleted": False,
                "IsGCStepCompleted": True,
                "SuperID": current_superid,
                "IsSynced": True
            }
            self._log(f"📡 Syncing current SuperID: {current_superid}")
            resp = requests.post(url, json=sync_payload, headers=headers, timeout=10)
            if resp.ok:
                self._log(f"✅ Current SuperID synced: {resp.status_code}")
                # Save current as previous for next time
                self.previous_synced_superid = current_superid
            else:
                self._log(f"❌ Failed to sync current SuperID: {resp.status_code} - {resp.text}")

        except Exception as e:
            self._log(f"❌ Sync request failed: {e}")
    
    def _post_unsync_status(self):
        try: 
            """Unsync previous SuperID"""
            if hasattr(self, 'previous_synced_superid') and self.previous_synced_superid:
                unsync_payload = {
                    "IsDCStepCompleted": False,
                    "IsGCStepCompleted": True,
                    "SuperID": self.previous_synced_superid,
                    "IsSynced": False
                }
                # Prepare endpoint
                parsed = urlparse(self.api_url.text().strip())
                base_url = f"{parsed.scheme}://{parsed.netloc}"
                url = base_url + "/rest/myservice/v1/MEA/MEASync"

                headers = {'Content-Type': 'application/json'}
                tok = getattr(self, '_api_token', None)
                if tok:
                    headers['Token'] = tok
                    headers['Authorization'] = f"Bearer {tok}"
                #print(f"Unsyncing previous SuperID: {self.previous_synced_superid}")
                self._log(f"🔁 Unsyncing previous SuperID: {self.previous_synced_superid}")
                resp = requests.post(url, json=unsync_payload, headers=headers, timeout=10)
                if resp.ok:
                    self._log(f"✅ Previous SuperID unsynced: {resp.status_code}")
                else:
                    self._log(f"❌ Failed to unsync previous SuperID: {resp.status_code} - {resp.text}")
        except Exception as e:
            self._log(f"❌ Unsync request failed: {e}")

    def _handle_gc_run_removal(self, file_name):
        """
        Handles GC run decrement and JSON cleanup when both FID and TCD files of a run are deleted.
        """
        match = re.match(r".*GC_(FID|TCD)-(\d{8})-(\d+)", file_name, re.IGNORECASE)
        if not match:
            return

        file_type = match.group(1).upper()      # FID or TCD
        date_part = match.group(2)              # e.g., 20250714
        run_part = match.group(3)               # e.g., 02
        run_key = f"{date_part}-{run_part}"     # "20250714-02"

        # Track what was deleted
        if not hasattr(self, "_gc_deleted_tracker"):
            self._gc_deleted_tracker = {}
        if run_key not in self._gc_deleted_tracker:
            self._gc_deleted_tracker[run_key] = set()

        self._gc_deleted_tracker[run_key].add(file_type)

        # Proceed only if both FID and TCD of this run were deleted
        if self._gc_deleted_tracker[run_key] == {"FID", "TCD"}:
            # 1. Decrement GC run count
            if hasattr(self, '_gc_file_counter') and self._gc_file_counter > 0:
                self._gc_file_counter -= 1
                # Save the decremented run count to GC_RUN_TRACKER_FILE
                try:
                    if hasattr(self, 'GC_RUN_TRACKER_FILE'):
                        with open(self.GC_RUN_TRACKER_FILE, 'w') as f:
                            json.dump({'count': self._gc_file_counter}, f)
                except Exception as e:
                    self._log(f"❌ Error saving updated GC run count: {e}")

                runs_label = getattr(self, 'PeakSimple_GC_runs', None)
                if runs_label:
                    runs_label.setText(f"GC Run: {self._gc_file_counter} completed")
                self._log(f"🗑 GC Run {run_key} fully removed. Decremented count.")

            # 2. Remove both FID and TCD files from JSON
            try:
                superid = self.current_experiment.strip("#") if hasattr(self, 'current_experiment') else ""
                if not superid:
                    return
                if not os.path.exists(SENT_FILES_FILE):
                    return

                with open(SENT_FILES_FILE, 'r') as f:
                    data = json.load(f)

                if superid in data:
                    original_count = len(data[superid])
                    data[superid] = [
                        f for f in data[superid]
                        if run_key not in f or not any(t in f.upper() for t in ("FID", "TCD"))
                    ]
                    removed_count = original_count - len(data[superid])
                    if removed_count:
                        self._log(f"🧹 Removed {removed_count} file(s) for GC run {run_key} from log")

                    with open(SENT_FILES_FILE, 'w') as f:
                        json.dump(data, f, indent=2)

            except Exception as e:
                self._log(f"❌ Error removing GC run from JSON: {e}")


    def _on_gc_run_changed(self, run_num: int):
        # Keep internal counter in sync
        self._gc_file_counter = run_num

        # Update label
        runs_label = getattr(self, "PeakSimple_GC_runs", None)
        if runs_label:
            runs_label.setText(f"GC Run: {run_num} completed")

        # Update the editable textbox (if present)
        runs_edit = getattr(self, "PeakSimple_GC_runs_edit", None)
        if runs_edit:
            runs_edit.setText(str(run_num))

        # Persist per SuperID
        sid = getattr(self, "current_superid", None)
        if sid:
            self.gc_run_tracker[sid] = run_num
            self._save_gc_tracker()

    def _log(self, msg):
        ts = time.strftime("%Y-%m-%d %H:%M:%S")
        self.log.append(f"[{ts}] {msg}")
        if hasattr(self, 'log_copy'):
            self.log_copy.append(f"[{ts}] {msg}")

    def closeEvent(self, event):
        try:
            self.observer.stop()
            self.observer.join()
            
        except:
            pass
        self._post_unsync_status()
        super().closeEvent(event)
        event.accept()
    
    def _update_experiments_model(self, items):
        """Update combobox items and the completer’s source in one place."""
        self._all_superids = items[:]  # keep a copy for any future logic
        self.fields.blockSignals(True)
        self.fields.clear()
        self.fields.addItems(items)
        self.fields.blockSignals(False)
        # refresh completer model
        self._experiments_model.setStringList(items)

    def _on_fields_return_pressed(self):
        """When user types a number/text and presses Enter, pick the best match and sync."""
        text = self.fields.lineEdit().text().strip()
        if not text:
            return
        # 1) exact match
        idx = self.fields.findText(text, Qt.MatchFixedString)
        if idx == -1:
            # 2) first 'contains' match (case-insensitive)
            lowered = text.lower()
            idx = next((i for i in range(self.fields.count())
                        if lowered in self.fields.itemText(i).lower()), -1)
        if idx != -1:
            self.fields.setCurrentIndex(idx)
            self._sync_experiment()

    def _open_token_dialog(self):
        dlg = QDialog(self)
        dlg.setWindowTitle("Update API Token")
        lay = QVBoxLayout(dlg)

        inp = QLineEdit(dlg)
        inp.setEchoMode(QLineEdit.Password)
        inp.setPlaceholderText("Enter new API token")
        lay.addWidget(QLabel("Enter a new token (will be used across the app):", dlg))
        lay.addWidget(inp)

        btns = QDialogButtonBox(QDialogButtonBox.Save | QDialogButtonBox.Cancel, parent=dlg)
        lay.addWidget(btns)
        btns.accepted.connect(dlg.accept)
        btns.rejected.connect(dlg.reject)

        if dlg.exec_() == QDialog.Accepted:
            token = inp.text().strip()
            if not token:
                QMessageBox.warning(self, "Invalid Token", "Token cannot be empty.")
                return
            # store in memory only
            self._api_token = token
            # keep engine in sync for code paths that read from engine
            self.engine.api_key = token
            # status ping (no token value shown)
            self._log("🔐 Token updated (hidden)")
            if hasattr(self, "_set_experiment_status"):
                self._set_experiment_status("API token updated for this session", "success")
    
    def _on_server_message(self):
        """Handle messages from the sync server"""
        data = self.socket.readAll().data().decode().strip()
        self._log(f"📩 Server says: {data}")

        # Example: react to SYNC signal
        if data == "SYNC":
            self.sync_status.setText("🟢 Synced by server")
            self.sync_status.setStyleSheet("color: green; font-weight: bold;")

        # Example: react to GC run updates
        if data.startswith("RUN_CHANGED:"):
            try:
                run_num = int(data.split(":")[1])
                self._on_gc_run_changed(run_num)  # reuse your existing function
                self._log(f"🔄 GC run updated from server → {run_num}")
            except Exception as e:
                self._log(f"⚠️ Invalid RUN_CHANGED payload: {e}")


if __name__ == '__main__':
    app = QApplication(sys.argv)
    win = MainWindow()
    win.show()
    sys.exit(app.exec_())
