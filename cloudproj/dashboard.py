"""Streamlit entry point. UI lives in ``app/dashboard.py``."""

from cloudproj_paths import ensure_sys_path

ensure_sys_path()

from app.dashboard import main

if __name__ == "__main__":
    main()
