import os
from pathlib import Path

ROOT = Path(os.getenv('JW_DATA', '/data')).absolute()
DSN = os.getenv('JW_DATABASE_URL', '')
MODE = os.getenv('JW_MODE', 'api')
VERSION = '0.17.16'
DEFAULT_POLICY = {'mode': 'local', 'account_ids': [], 'max_size_gb': 1000, 'min_free_gb': 50,
                  'retain_seeding': True, 'seed_enabled': True, 'delete_after_upload': False, 'quality': '2160p',
                  'download_limit_kib': 4096, 'max_active': 2, 'upgrade': False}
DEFAULT_SYSTEM = {'paused': True, 'poll_seconds': 60, 'user_active_quota': 5,
                  'index_interval': 21600, 'index_page_size': 100, 'index_max_dirs': 2000,
                  'missing_grace_hours': 168, 'auto_update': False, 'maintenance_start': 3,
                  'maintenance_end': 5, 'timezone': 'Asia/Shanghai'}
