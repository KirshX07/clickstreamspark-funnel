"""REES46 Clickstream Big Data Analytics — Dual-Theme Enterprise BI Dashboard.

Implements the Presentation Layer of the Reduce-then-Render pipeline:
"Rancang Bangun Pipeline Analytics Clickstream E-Commerce Skala Besar
Menggunakan Framework Apache Spark untuk Pemodelan Conversion Funnel".
"""

from __future__ import annotations

import html
import json
from pathlib import Path
from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from db_connector import (
    ConnectionStatus,
    clear_query_cache,
    get_db_engine,
    load_all_serving_tables,
    resolve_database_url,
)
from push_to_db import (
    FALLBACK_GENERATORS,
    TABLE_SPEC_BY_NAME,
    TABLE_SPECS,
    push_datasets_to_db,
    validate_and_prepare_records,
)


st.set_page_config(
    layout="wide",
    page_title="Clickstream Big Data Analytics | Apache Spark",
    page_icon="⚡",
    initial_sidebar_state="expanded",
)

SYSTEM_RAM_CEILING_GB = 12.67

PAGES: tuple[tuple[str, str, str], ...] = (
    ("funnel", "📊", "Conversion Funnel"),
    ("temporal", "⏱️", "Temporal Dynamics"),
    ("benchmark", "⚡", "Compute Benchmark"),
    ("sampling_ml", "🧪", "Sampling & ML"),
    ("csv_sync", "🔄", "CSV / DB Sync"),
)
PAGE_KEYS = {key for key, _, _ in PAGES}
PAGE_LABELS = {key: label for key, _, label in PAGES}

# =============================================================================
# DESIGN TOKENS (FLUX BENTO ANALYTICS — LIGHT & DARK THEMES, WCAG AA)
# Customize `--primary`, `--lime`, and `--lavender` here to rebrand the app.
# =============================================================================
THEME_TOKENS: dict[str, dict[str, str]] = {
    "light": {
        "bg": "#EAECEF",
        "surface": "#F4F5F8",
        "card": "#FFFFFF",
        "card_elevated": "#F8F9FB",
        "card_spotlight": "#1A1D1F",
        "sidebar_bg": "#1A1D1F",
        "sidebar_surface": "#25292D",
        "sidebar_text": "#F3F4F6",
        "sidebar_muted": "#9CA3AF",
        "sidebar_active_bg": "#FFFFFF",
        "sidebar_active_text": "#181A1C",
        "text": "#181A1C",
        "text_muted": "#64748B",
        "border": "#E4E7EC",
        "border_strong": "#CBD5E1",
        "grid": "#ECEFF4",
        "primary": "#1A1D1F",
        "primary_hover": "#2E3338",
        "primary_text": "#FFFFFF",
        "primary_soft": "#F1F5F9",
        "accent": "#8B5CF6",
        "accent_soft": "#F5F3FF",
        "lime": "#D2F161",
        "lime_text": "#181A1C",
        "lime_chart": "#A6DC28",
        "lavender": "#B4A5F8",
        "lavender_deep": "#6D28D9",
        "carbon": "#1F2124",
        "success": "#10B981",
        "success_soft": "#ECFDF5",
        "success_text": "#065F46",
        "warning": "#F59E0B",
        "warning_soft": "#FFFBEB",
        "warning_text": "#92400E",
        "error": "#EF4444",
        "error_soft": "#FEF2F2",
        "error_text": "#991B1B",
        "row_zebra": "#F8FAFC",
        "row_hover": "#F3F0FF",
        "tooltip_bg": "#181A1C",
        "tooltip_text": "#F8FAFC",
        "shadow_card": "0 2px 10px rgba(17, 24, 39, 0.04)",
        "shadow_hover": "0 10px 26px rgba(17, 24, 39, 0.08)",
    },
    "dark": {
        "bg": "#111315",
        "surface": "#181A1E",
        "card": "#1E2126",
        "card_elevated": "#262A31",
        "card_spotlight": "#15171A",
        "sidebar_bg": "#0D0F11",
        "sidebar_surface": "#1A1D21",
        "sidebar_text": "#F3F4F6",
        "sidebar_muted": "#9CA3AF",
        "sidebar_active_bg": "#D2F161",
        "sidebar_active_text": "#141618",
        "text": "#F3F4F6",
        "text_muted": "#9CA3AF",
        "border": "#2D323B",
        "border_strong": "#3F4652",
        "grid": "#2A2F38",
        "primary": "#D2F161",
        "primary_hover": "#E0F87E",
        "primary_text": "#141618",
        "primary_soft": "rgba(210, 241, 97, 0.14)",
        "accent": "#A78BFA",
        "accent_soft": "rgba(167, 139, 250, 0.16)",
        "lime": "#D2F161",
        "lime_text": "#141618",
        "lime_chart": "#D2F161",
        "lavender": "#B8A9FA",
        "lavender_deep": "#C4B5FD",
        "carbon": "#E2E8F0",
        "success": "#34D399",
        "success_soft": "rgba(16, 185, 129, 0.16)",
        "success_text": "#6EE7B7",
        "warning": "#FBBF24",
        "warning_soft": "rgba(245, 158, 11, 0.16)",
        "warning_text": "#FDE68A",
        "error": "#F87171",
        "error_soft": "rgba(248, 113, 113, 0.16)",
        "error_text": "#FCA5A5",
        "row_zebra": "#191C21",
        "row_hover": "rgba(210, 241, 97, 0.08)",
        "tooltip_bg": "#0F1114",
        "tooltip_text": "#F8FAFC",
        "shadow_card": "0 2px 10px rgba(0, 0, 0, 0.25), inset 0 1px 0 rgba(255, 255, 255, 0.04)",
        "shadow_hover": "0 10px 26px rgba(0, 0, 0, 0.36), inset 0 1px 0 rgba(255, 255, 255, 0.08)",
    },
}

PLOTLY_CONFIG: dict[str, Any] = {
    "displayModeBar": False,
    "displaylogo": False,
    "responsive": True,
}


def _resolve_active_theme() -> str:
    """Resolve active theme from session state, URL query param, or client hint."""
    qp_theme = st.query_params.get("theme")
    if "theme_mode" not in st.session_state:
        if qp_theme in ("light", "dark"):
            initial_theme = str(qp_theme)
        else:
            sec_ch = ""
            try:
                sec_ch = str(st.context.headers.get("Sec-CH-Prefers-Color-Scheme", "")).lower()
            except Exception:
                sec_ch = ""
            initial_theme = "dark" if "dark" in sec_ch else "light"
        st.session_state["theme_mode"] = initial_theme
    elif qp_theme in ("light", "dark") and st.session_state.get("theme_synced") is not True:
        st.session_state["theme_mode"] = str(qp_theme)
        st.session_state["theme_synced"] = True
    return str(st.session_state["theme_mode"])


def _inject_theme_css(theme_mode: str) -> None:
    """Inject Flux Bento dual-theme CSS variables, dark sidebar, bento grid, and table styles."""
    t = THEME_TOKENS[theme_mode]
    st.markdown(
        f"""
        <style>
        @import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@500;600;700;800&family=Inter:wght@400;500;600;700&display=swap');

        :root {{
            --bg: {t["bg"]};
            --surface: {t["surface"]};
            --card: {t["card"]};
            --card-elevated: {t["card_elevated"]};
            --card-spotlight: {t["card_spotlight"]};
            --sidebar-bg: {t["sidebar_bg"]};
            --sidebar-surface: {t["sidebar_surface"]};
            --sidebar-text: {t["sidebar_text"]};
            --sidebar-muted: {t["sidebar_muted"]};
            --sidebar-active-bg: {t["sidebar_active_bg"]};
            --sidebar-active-text: {t["sidebar_active_text"]};
            --text: {t["text"]};
            --text-muted: {t["text_muted"]};
            --border: {t["border"]};
            --border-strong: {t["border_strong"]};
            --primary: {t["primary"]};
            --primary-hover: {t["primary_hover"]};
            --primary-text: {t["primary_text"]};
            --primary-soft: {t["primary_soft"]};
            --accent: {t["accent"]};
            --accent-soft: {t["accent_soft"]};
            --lime: {t["lime"]};
            --lime-text: {t["lime_text"]};
            --lime-chart: {t["lime_chart"]};
            --lavender: {t["lavender"]};
            --lavender-deep: {t["lavender_deep"]};
            --carbon: {t["carbon"]};
            --success: {t["success"]};
            --success-soft: {t["success_soft"]};
            --success-text: {t["success_text"]};
            --warning: {t["warning"]};
            --warning-soft: {t["warning_soft"]};
            --warning-text: {t["warning_text"]};
            --error: {t["error"]};
            --error-soft: {t["error_soft"]};
            --error-text: {t["error_text"]};
            --row-zebra: {t["row_zebra"]};
            --row-hover: {t["row_hover"]};
            --shadow-card: {t["shadow_card"]};
            --shadow-hover: {t["shadow_hover"]};
            --radius-sm: 12px;
            --radius-md: 20px;
            --radius-lg: 24px;
            --transition-theme: background-color 250ms ease, color 250ms ease, border-color 250ms ease, box-shadow 250ms ease;
        }}

        .stApp,
        [data-testid="stAppViewContainer"],
        [data-testid="stHeader"] {{
            background-color: var(--bg) !important;
            color: var(--text) !important;
            font-family: 'Plus Jakarta Sans', 'Inter', -apple-system, BlinkMacSystemFont, sans-serif;
            transition: var(--transition-theme);
        }}

        [data-testid="stHeader"] {{
            border-bottom: none !important;
        }}

        [data-testid="stDecoration"] {{
            display: none !important;
        }}

        /* =============================================================
           FLUX DARK CARBON SIDEBAR (ALWAYS HIGH-CONTRAST)
           ============================================================= */
        [data-testid="stSidebar"],
        [data-testid="stSidebar"] > div,
        [data-testid="stSidebarContent"],
        [data-testid="stSidebarUserContent"] {{
            background-color: var(--sidebar-bg) !important;
        }}

        [data-testid="stSidebar"] {{
            border-right: 1px solid rgba(255, 255, 255, 0.06) !important;
            transition: var(--transition-theme);
        }}

        [data-testid="stSidebar"] [data-testid="stVerticalBlockBorderWrapper"] {{
            background-color: transparent !important;
            border: none !important;
            box-shadow: none !important;
            padding: 0 !important;
            border-radius: 0 !important;
        }}

        [data-testid="stSidebar"] h1,
        [data-testid="stSidebar"] h2,
        [data-testid="stSidebar"] h3,
        [data-testid="stSidebar"] h4,
        [data-testid="stSidebar"] p,
        [data-testid="stSidebar"] span,
        [data-testid="stSidebar"] label {{
            color: var(--sidebar-text) !important;
        }}

        [data-testid="stSidebar"] hr {{
            border-color: rgba(255, 255, 255, 0.1) !important;
            margin: 14px 0 !important;
        }}

        /* Sidebar Navigation Buttons -> Pill Capsules */
        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-secondary"] {{
            background-color: transparent !important;
            border: 1px solid transparent !important;
            border-radius: 9999px !important;
            color: var(--sidebar-muted) !important;
            justify-content: flex-start !important;
            padding: 0 16px !important;
            min-height: 44px !important;
        }}

        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-secondary"] p {{
            color: #D1D5DB !important;
            font-weight: 500 !important;
        }}

        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-secondary"]:hover:not(:disabled) {{
            background-color: rgba(255, 255, 255, 0.08) !important;
            border-color: rgba(255, 255, 255, 0.08) !important;
        }}

        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-secondary"]:hover:not(:disabled) p {{
            color: #FFFFFF !important;
        }}

        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-primary"] {{
            background-color: var(--sidebar-active-bg) !important;
            border: 1px solid var(--sidebar-active-bg) !important;
            border-radius: 9999px !important;
            color: var(--sidebar-active-text) !important;
            justify-content: flex-start !important;
            padding: 0 16px !important;
            min-height: 44px !important;
            box-shadow: 0 6px 18px rgba(0, 0, 0, 0.25) !important;
        }}

        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-primary"] p,
        [data-testid="stSidebar"] .stButton > button[data-testid="stBaseButton-primary"] span {{
            color: var(--sidebar-active-text) !important;
            font-weight: 700 !important;
        }}

        [data-testid="stSidebar"] [data-baseweb="select"] > div {{
            background-color: var(--sidebar-surface) !important;
            border-color: rgba(255, 255, 255, 0.14) !important;
            color: var(--sidebar-text) !important;
            border-radius: 14px !important;
        }}

        [data-testid="stSidebar"] [data-baseweb="tag"] {{
            background-color: var(--lime) !important;
            color: var(--lime-text) !important;
            border-radius: 9999px !important;
            font-weight: 700 !important;
        }}

        [data-testid="stSidebar"] [data-baseweb="tag"] span {{
            color: var(--lime-text) !important;
        }}

        .flux-sidebar-brand {{
            display: flex;
            align-items: center;
            gap: 10px;
            padding: 4px 4px 16px 4px;
        }}

        .flux-brand-mark {{
            width: 34px;
            height: 34px;
            border-radius: 11px;
            background: var(--lime);
            color: var(--lime-text);
            display: flex;
            align-items: center;
            justify-content: center;
            font-weight: 800;
            font-size: 1.05rem;
            box-shadow: 0 4px 12px rgba(210, 241, 97, 0.28);
        }}

        .flux-brand-title {{
            font-size: 1.18rem;
            font-weight: 800;
            letter-spacing: -0.02em;
            color: #FFFFFF !important;
            line-height: 1.1;
        }}

        .flux-brand-sub {{
            font-size: 0.72rem;
            color: #9CA3AF !important;
            font-weight: 500;
        }}

        .flux-sidebar-lime-card {{
            background: linear-gradient(150deg, #DCF76B 0%, #C6EA49 100%);
            border-radius: 20px;
            padding: 16px;
            margin-top: 12px;
            margin-bottom: 12px;
            color: #181A1C !important;
            box-shadow: 0 10px 24px rgba(0, 0, 0, 0.28);
        }}

        .flux-sidebar-lime-card * {{
            color: #181A1C !important;
        }}

        .flux-lime-title {{
            font-size: 0.94rem;
            font-weight: 800;
            letter-spacing: -0.015em;
            margin-bottom: 4px;
        }}

        .flux-lime-desc {{
            font-size: 0.75rem;
            line-height: 1.4;
            opacity: 0.88;
            margin-bottom: 10px;
        }}

        .flux-lime-badge {{
            display: inline-flex;
            align-items: center;
            gap: 6px;
            background-color: #181A1C;
            color: #FFFFFF !important;
            border-radius: 9999px;
            padding: 6px 12px;
            font-size: 0.74rem;
            font-weight: 700;
        }}

        .block-container {{
            padding-top: 0.9rem;
            padding-bottom: 4.5rem;
            max-width: 1440px;
        }}

        h1, h2, h3, h4, p, li, label, span {{
            color: var(--text);
        }}

        code {{
            background-color: var(--surface) !important;
            color: var(--lavender-deep) !important;
            border: 1px solid var(--border) !important;
            border-radius: 6px !important;
            padding: 2px 7px !important;
            font-size: 0.84em !important;
        }}

        /* Global Accessible Buttons & Pill Controls */
        button, [role="button"], select, input, a {{
            transition: var(--transition-theme), transform 150ms ease;
        }}

        .stButton > button,
        .stDownloadButton > button,
        [data-testid="stBaseButton-secondary"],
        [data-testid="stPopoverButton"],
        [data-testid="stPopover"] button {{
            min-height: 44px !important;
            border-radius: 9999px !important;
            border: 1px solid var(--border) !important;
            background-color: var(--card) !important;
            color: var(--text) !important;
            font-weight: 600 !important;
            font-size: 0.84rem !important;
            padding: 0 16px !important;
            white-space: nowrap !important;
            box-shadow: var(--shadow-card);
        }}

        .stButton > button p,
        .stDownloadButton > button p,
        [data-testid="stBaseButton-secondary"] p,
        [data-testid="stPopoverButton"] p,
        [data-testid="stPopover"] button p {{
            color: var(--text) !important;
            white-space: nowrap !important;
        }}

        .stButton > button:hover:not(:disabled),
        .stDownloadButton > button:hover:not(:disabled),
        [data-testid="stBaseButton-secondary"]:hover:not(:disabled),
        [data-testid="stPopoverButton"]:hover:not(:disabled),
        [data-testid="stPopover"] button:hover:not(:disabled) {{
            border-color: var(--border-strong) !important;
            background-color: var(--surface) !important;
            transform: translateY(-1px);
        }}

        .stButton > button[data-testid="stBaseButton-primary"],
        [data-testid="stBaseButton-primary"] {{
            min-height: 44px !important;
            border-radius: 9999px !important;
            background-color: var(--primary) !important;
            border: 1px solid var(--primary) !important;
            color: var(--primary-text) !important;
            font-weight: 700 !important;
            font-size: 0.84rem !important;
            padding: 0 16px !important;
            white-space: nowrap !important;
        }}

        .stButton > button[data-testid="stBaseButton-primary"] p,
        .stButton > button[data-testid="stBaseButton-primary"] span,
        [data-testid="stBaseButton-primary"] p {{
            color: var(--primary-text) !important;
            white-space: nowrap !important;
        }}

        .stButton > button[data-testid="stBaseButton-primary"]:hover:not(:disabled),
        [data-testid="stBaseButton-primary"]:hover:not(:disabled) {{
            background-color: var(--primary-hover) !important;
            border-color: var(--primary-hover) !important;
        }}

        [data-baseweb="popover"],
        [data-baseweb="menu"],
        [role="listbox"] {{
            background-color: var(--card-elevated) !important;
            border-color: var(--border) !important;
            color: var(--text) !important;
            border-radius: 16px !important;
        }}

        [role="option"] {{
            background-color: var(--card-elevated) !important;
            color: var(--text) !important;
        }}

        [role="option"]:hover {{
            background-color: var(--primary-soft) !important;
            color: var(--text) !important;
        }}

        .stButton > button:active:not(:disabled) {{
            transform: scale(0.98);
        }}

        .stButton > button:disabled {{
            opacity: 0.48 !important;
            cursor: not-allowed !important;
        }}

        button:focus-visible,
        input:focus-visible,
        select:focus-visible,
        a:focus-visible {{
            outline: 2px solid var(--accent) !important;
            outline-offset: 2px !important;
        }}

        /* Pill Search & Rounded Select Controls */
        [data-testid="stTextInputRootElement"],
        [data-baseweb="input"],
        [data-baseweb="input"] > div,
        [data-baseweb="base-input"] {{
            min-height: 44px !important;
            background-color: var(--card) !important;
            border-color: var(--border) !important;
            border-radius: 9999px !important;
            color: var(--text) !important;
            box-shadow: none !important;
        }}

        [data-testid="stTextInputRootElement"] {{
            border: 1px solid var(--border) !important;
            padding-left: 8px !important;
            box-shadow: var(--shadow-card) !important;
        }}

        [data-baseweb="input"] > div,
        [data-baseweb="base-input"] {{
            border: none !important;
        }}

        [data-baseweb="select"] > div {{
            min-height: 44px !important;
            background-color: var(--card-elevated) !important;
            border-color: var(--border) !important;
            border-radius: var(--radius-sm) !important;
            color: var(--text) !important;
        }}

        [data-baseweb="input"] input {{
            color: var(--text) !important;
            caret-color: var(--accent) !important;
        }}

        [data-baseweb="input"] input::placeholder,
        input::placeholder {{
            color: var(--text-muted) !important;
            opacity: 1 !important;
        }}

        [data-testid="InputInstructions"] {{
            color: var(--text-muted) !important;
        }}

        /* =============================================================
           FLUX UTILITY PROFILE BAR + HERO HEADER
           ============================================================= */
        .flux-profile-pill {{
            display: inline-flex;
            align-items: center;
            gap: 10px;
            padding: 4px 12px 4px 4px;
            border-radius: 9999px;
            background-color: transparent;
        }}

        .flux-avatar {{
            width: 38px;
            height: 38px;
            border-radius: 50%;
            background: linear-gradient(135deg, var(--lavender) 0%, var(--lime) 100%);
            color: #181A1C !important;
            font-weight: 800;
            font-size: 0.85rem;
            display: flex;
            align-items: center;
            justify-content: center;
            flex-shrink: 0;
        }}

        .flux-profile-name {{
            font-size: 0.86rem;
            font-weight: 700;
            color: var(--text);
            line-height: 1.2;
        }}

        .flux-profile-sub {{
            font-size: 0.72rem;
            color: var(--text-muted);
            line-height: 1.2;
        }}

        .flux-hero-header {{
            background-color: transparent;
            padding: 4px 2px 12px 2px;
            display: flex;
            flex-wrap: wrap;
            align-items: flex-end;
            justify-content: space-between;
            gap: 12px;
        }}

        h1.flux-hero-title {{
            font-size: 1.85rem !important;
            font-weight: 800 !important;
            line-height: 1.15 !important;
            color: var(--text) !important;
            margin: 0 !important;
            padding: 0 !important;
            letter-spacing: -0.03em;
        }}

        p.flux-hero-subtitle {{
            font-size: 0.82rem !important;
            line-height: 1.4 !important;
            color: var(--text-muted) !important;
            margin: 4px 0 0 0 !important;
            padding: 0 !important;
        }}

        .flux-hero-meta {{
            display: flex;
            flex-wrap: wrap;
            align-items: center;
            gap: 10px;
        }}

        .flux-date-pill {{
            display: inline-flex;
            align-items: center;
            gap: 6px;
            background-color: var(--card);
            border: 1px solid var(--border);
            color: var(--text);
            padding: 7px 14px;
            border-radius: 9999px;
            font-size: 0.78rem;
            font-weight: 600;
            box-shadow: var(--shadow-card);
            white-space: nowrap;
        }}

        /* Status Pills */
        .status-pill {{
            display: inline-flex;
            align-items: center;
            gap: 6px;
            padding: 7px 14px;
            border-radius: 9999px;
            font-size: 0.78rem;
            font-weight: 700;
            border: 1px solid transparent;
            white-space: nowrap;
        }}

        .status-pill-success {{
            background-color: var(--lime);
            color: var(--lime-text) !important;
        }}

        .status-pill-warning {{
            background-color: var(--warning-soft);
            color: var(--warning-text) !important;
            border-color: var(--warning);
        }}

        .status-pill-error {{
            background-color: var(--error-soft);
            color: var(--error-text) !important;
            border-color: var(--error);
        }}

        .status-pill-primary {{
            background-color: var(--lavender);
            color: #181A1C !important;
        }}

        .status-dot {{
            width: 8px;
            height: 8px;
            border-radius: 50%;
            display: inline-block;
        }}

        /* =============================================================
           BENTO CARDS & CONTAINERS (SCOPED TO MAIN CONTENT ONLY)
           ============================================================= */
        .stMain [data-testid="stVerticalBlockBorderWrapper"] {{
            background-color: var(--card) !important;
            border: 1px solid var(--border) !important;
            border-radius: var(--radius-lg) !important;
            padding: 8px !important;
            box-shadow: var(--shadow-card);
            transition: var(--transition-theme), transform 180ms ease;
        }}

        .stMain [data-testid="stVerticalBlockBorderWrapper"]:hover {{
            border-color: var(--border-strong) !important;
        }}

        /* Bento KPI Strip */
        .kpi-grid {{
            display: grid;
            grid-template-columns: repeat(4, minmax(0, 1fr));
            gap: 14px;
            margin-bottom: 16px;
        }}

        .kpi-card {{
            background-color: var(--card);
            border: 1px solid var(--border);
            border-radius: var(--radius-lg);
            padding: 16px 18px;
            box-shadow: var(--shadow-card);
            transition: var(--transition-theme), transform 180ms ease;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            gap: 10px;
        }}

        .kpi-card:hover {{
            transform: translateY(-2px);
            box-shadow: var(--shadow-hover);
            border-color: var(--border-strong);
        }}

        .kpi-top-row {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 6px;
        }}

        .kpi-icon-title {{
            display: flex;
            align-items: center;
            gap: 8px;
            min-width: 0;
        }}

        .bento-icon-circle {{
            width: 30px;
            height: 30px;
            border-radius: 50%;
            border: 1px solid var(--border);
            background-color: var(--surface);
            display: inline-flex;
            align-items: center;
            justify-content: center;
            font-size: 0.85rem;
            flex-shrink: 0;
        }}

        .kpi-label {{
            font-size: 0.78rem;
            font-weight: 700;
            line-height: 1.2;
            color: var(--text);
            white-space: normal;
        }}

        .bento-more {{
            color: var(--text-muted);
            font-size: 1rem;
            font-weight: 700;
            line-height: 1;
        }}

        .kpi-main-row {{
            display: flex;
            flex-wrap: wrap;
            align-items: baseline;
            gap: 10px;
        }}

        .kpi-value {{
            font-size: 1.72rem;
            font-weight: 800;
            line-height: 1.1;
            letter-spacing: -0.03em;
            color: var(--text);
            font-variant-numeric: tabular-nums lining-nums;
        }}

        .kpi-footer-row {{
            display: flex;
            align-items: center;
            justify-content: space-between;
            gap: 8px;
        }}

        .kpi-trend {{
            display: inline-flex;
            align-items: center;
            gap: 4px;
            font-size: 0.72rem;
            font-weight: 700;
            padding: 3px 9px;
            border-radius: 9999px;
            white-space: nowrap;
            flex-shrink: 0;
            font-variant-numeric: tabular-nums lining-nums;
        }}

        .kpi-trend-lime {{
            background-color: var(--lime);
            color: var(--lime-text) !important;
        }}

        .kpi-trend-lavender {{
            background-color: var(--lavender);
            color: #181A1C !important;
        }}

        .kpi-trend-down {{
            background-color: var(--warning-soft);
            color: var(--warning-text) !important;
        }}

        .kpi-subcaption {{
            font-size: 0.76rem;
            color: var(--text-muted);
            font-variant-numeric: tabular-nums lining-nums;
        }}

        /* Bento Hero Cards (Reference Layout Showcase) */
        .bento-card {{
            background-color: var(--card);
            border: 1px solid var(--border);
            border-radius: var(--radius-lg);
            padding: 20px 22px;
            box-shadow: var(--shadow-card);
            height: 100%;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            gap: 14px;
        }}

        .bento-card-dark {{
            background-color: var(--card-spotlight);
            border: 1px solid rgba(255, 255, 255, 0.08);
            border-radius: var(--radius-lg);
            padding: 20px 22px;
            box-shadow: 0 12px 30px rgba(0, 0, 0, 0.22);
            color: #F8FAFC !important;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            gap: 14px;
        }}

        .bento-card-dark * {{
            color: #F8FAFC;
        }}

        .bento-card-dark .bento-icon-circle {{
            background-color: rgba(255, 255, 255, 0.08);
            border-color: rgba(255, 255, 255, 0.12);
        }}

        .bento-spotlight-metrics {{
            display: flex;
            flex-wrap: wrap;
            gap: 24px;
            align-items: center;
        }}

        .bento-pill-stat {{
            display: flex;
            align-items: center;
            gap: 10px;
        }}

        .bento-vbar {{
            width: 5px;
            height: 34px;
            border-radius: 9999px;
            display: inline-block;
        }}

        .bento-progress-list {{
            display: flex;
            flex-direction: column;
            gap: 12px;
        }}

        .bento-progress-head {{
            display: flex;
            align-items: baseline;
            justify-content: space-between;
            margin-bottom: 5px;
            font-variant-numeric: tabular-nums;
        }}

        .bento-progress-pct {{
            font-size: 1.15rem;
            font-weight: 800;
            color: var(--text);
        }}

        .bento-progress-name {{
            font-size: 0.78rem;
            font-weight: 600;
            color: var(--text-muted);
            display: inline-flex;
            align-items: center;
            gap: 6px;
        }}

        .bento-progress-track {{
            width: 100%;
            height: 8px;
            border-radius: 9999px;
            background-color: var(--surface);
            overflow: hidden;
        }}

        .bento-progress-fill {{
            height: 100%;
            border-radius: 9999px;
        }}

        /* Chart Card Heading & Executive Takeaway */
        .chart-card-title {{
            font-size: 0.98rem;
            font-weight: 700;
            line-height: 1.35;
            color: var(--text);
            margin: 0 0 6px 0;
            letter-spacing: -0.015em;
        }}

        .takeaway-card {{
            background-color: var(--surface);
            border: 1px solid var(--border);
            border-left: 4px solid var(--lavender-deep);
            border-radius: var(--radius-sm);
            padding: 12px 16px;
            margin-top: 8px;
            font-size: 0.86rem;
            line-height: 1.5;
            color: var(--text);
            font-variant-numeric: tabular-nums lining-nums;
        }}

        .takeaway-card-success {{ border-left-color: var(--success); background-color: var(--success-soft); }}
        .takeaway-card-warning {{ border-left-color: var(--warning); background-color: var(--warning-soft); }}
        .takeaway-card-error {{ border-left-color: var(--error); background-color: var(--error-soft); }}

        .takeaway-title {{
            font-size: 0.72rem;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            color: var(--text-muted);
            margin-bottom: 4px;
        }}

        /* Modern Interactive HTML Table */
        .modern-table-wrap {{
            max-height: 360px;
            overflow: auto;
            border: 1px solid var(--border);
            border-radius: 16px;
            background-color: var(--card);
        }}

        .modern-table {{
            width: 100%;
            border-collapse: collapse;
            font-size: 0.84rem;
            font-variant-numeric: tabular-nums lining-nums;
        }}

        .modern-table thead th {{
            position: sticky;
            top: 0;
            z-index: 2;
            background-color: var(--surface);
            color: var(--text-muted);
            font-weight: 700;
            font-size: 0.74rem;
            text-transform: uppercase;
            letter-spacing: 0.04em;
            text-align: left;
            padding: 11px 14px;
            border-bottom: 1px solid var(--border-strong);
            white-space: nowrap;
        }}

        .modern-table tbody td {{
            padding: 11px 14px;
            border-bottom: 1px solid var(--border);
            color: var(--text);
            white-space: nowrap;
        }}

        .modern-table tbody tr:nth-child(even) {{
            background-color: var(--row-zebra);
        }}

        .modern-table tbody tr:hover {{
            background-color: var(--row-hover);
        }}

        /* Loading Skeleton Shimmer */
        @keyframes shimmer {{
            0% {{ background-position: -400px 0; }}
            100% {{ background-position: 400px 0; }}
        }}

        .skeleton-box {{
            height: 84px;
            border-radius: var(--radius-sm);
            background: linear-gradient(90deg, var(--surface) 25%, var(--border) 50%, var(--surface) 75%);
            background-size: 800px 100%;
            animation: shimmer 1.4s infinite linear;
        }}

        /* Mobile Bottom Navigation (visible <= 768px) */
        .mobile-bottom-nav {{
            display: none;
        }}

        @media (max-width: 1024px) {{
            .kpi-grid {{
                grid-template-columns: repeat(2, minmax(0, 1fr));
            }}
        }}

        @media (max-width: 768px) {{
            .kpi-grid {{
                grid-template-columns: 1fr;
            }}
            .mobile-bottom-nav {{
                display: flex;
                position: fixed;
                bottom: 0;
                left: 0;
                right: 0;
                z-index: 999;
                background-color: var(--sidebar-bg);
                border-top: 1px solid rgba(255, 255, 255, 0.1);
                padding: 4px 8px;
                justify-content: space-around;
                box-shadow: 0 -4px 16px rgba(0, 0, 0, 0.24);
            }}
            .mobile-nav-item {{
                display: flex;
                flex-direction: column;
                align-items: center;
                justify-content: center;
                min-height: 44px;
                min-width: 56px;
                padding: 4px 8px;
                border-radius: 9999px;
                text-decoration: none !important;
                font-size: 0.68rem;
                font-weight: 600;
                color: #9CA3AF !important;
            }}
            .mobile-nav-item.active {{
                background-color: var(--lime);
                color: #181A1C !important;
            }}
        }}
        </style>
        """,
        unsafe_allow_html=True,
    )


def _build_sparkline_svg(values: list[float], stroke_color: str) -> str:
    """Generate a compact crisp inline SVG sparkline for KPI cards."""
    if len(values) < 2:
        return ""
    v_min, v_max = min(values), max(values)
    span = (v_max - v_min) if v_max != v_min else 1.0
    width, height, pad = 76, 26, 3
    points = []
    for idx, val in enumerate(values):
        x = pad + (idx / (len(values) - 1)) * (width - 2 * pad)
        y = height - pad - ((val - v_min) / span) * (height - 2 * pad)
        points.append(f"{x:.1f},{y:.1f}")
    pts_str = " ".join(points)
    return (
        f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
        f'aria-hidden="true">'
        f'<polyline fill="none" stroke="{stroke_color}" stroke-width="2.2" '
        f'stroke-linecap="round" stroke-linejoin="round" points="{pts_str}" />'
        f"</svg>"
    )


def _apply_plotly_theme(
    fig: go.Figure,
    theme_mode: str,
    xaxis_title: str = "",
    yaxis_title: str = "",
    height: int = 370,
    hovermode: str = "x unified",
) -> go.Figure:
    """Apply theme-aware light/dark styling, subtle gridlines, and smooth transitions."""
    t = THEME_TOKENS[theme_mode]
    fig.update_layout(
        title=dict(text=""),
        font=dict(
            size=12,
            color=t["text_muted"],
            family="Plus Jakarta Sans, Inter, -apple-system, BlinkMacSystemFont, sans-serif",
        ),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        height=height,
        margin=dict(l=14, r=14, t=44, b=48),
        hovermode=hovermode,
        transition=dict(duration=250, easing="cubic-in-out"),
        hoverlabel=dict(
            bgcolor=t["tooltip_bg"],
            bordercolor=t["border_strong"],
            font=dict(color=t["tooltip_text"], size=12),
        ),
        legend=dict(
            title_text="",
            orientation="h",
            yanchor="bottom",
            y=1.02,
            xanchor="left",
            x=0.0,
            bgcolor="rgba(0,0,0,0)",
            font=dict(size=12, color=t["text_muted"]),
        ),
    )
    fig.update_xaxes(
        title_text=xaxis_title,
        showgrid=False,
        linecolor=t["border"],
        tickfont=dict(color=t["text_muted"]),
        title_font=dict(color=t["text_muted"], size=12),
    )
    fig.update_yaxes(
        title_text=yaxis_title,
        showgrid=True,
        gridcolor=t["grid"],
        gridwidth=1,
        zerolinecolor=t["border"],
        tickfont=dict(color=t["text_muted"]),
        title_font=dict(color=t["text_muted"], size=12),
    )
    return fig


def _render_chart_title(title: str) -> None:
    """Render wrapping HTML card heading with subtle Flux icon accent."""
    st.markdown(
        f'<div class="chart-card-title">{html.escape(title)}</div>',
        unsafe_allow_html=True,
    )


def _render_takeaway_card(
    title: str,
    body_html: str,
    variant: str = "default",
) -> None:
    """Render an Executive Takeaway insight card."""
    variant_class = {
        "default": "",
        "success": "takeaway-card-success",
        "warning": "takeaway-card-warning",
        "error": "takeaway-card-error",
    }.get(variant, "")
    st.markdown(
        f"""
        <div class="takeaway-card {variant_class}" role="region" aria-label="{html.escape(title)}">
            <div class="takeaway-title">{html.escape(title)}</div>
            <div>{body_html}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _format_cell_badge(col_name: str, val: Any) -> str:
    """Format cell values with semantic HTML badges for statuses and stages."""
    if val is None or pd.isna(val):
        return '<span style="color: var(--text-muted);">—</span>'

    text_val = str(val)
    lowered_col = col_name.lower()
    lowered_val = text_val.lower()

    if "status" in lowered_col:
        if "oom" in lowered_val or "fail" in lowered_val or "error" in lowered_val:
            return (
                '<span class="status-pill status-pill-error">'
                f"{html.escape(text_val)}</span>"
            )
        if "success" in lowered_val:
            return (
                '<span class="status-pill status-pill-success">'
                f"{html.escape(text_val)}</span>"
            )

    if lowered_col == "tahap_funnel":
        if "purchase" in lowered_val:
            return (
                '<span class="status-pill status-pill-success">'
                f"{html.escape(text_val)}</span>"
            )
        if "cart" in lowered_val:
            return (
                '<span class="status-pill status-pill-warning">'
                f"{html.escape(text_val)}</span>"
            )
        return (
            '<span class="status-pill status-pill-primary">'
            f"{html.escape(text_val)}</span>"
        )

    if isinstance(val, int):
        return f"{val:,}"
    if isinstance(val, float):
        return f"{val:,.3f}" if abs(val) < 100 else f"{val:,.2f}"
    return html.escape(text_val)


TABLE_HEADER_LABELS: dict[str, str] = {
    "tahap_funnel": "Tahap Funnel",
    "jumlah_sesi_unik": "Sesi Unik",
    "retensi_kumulatif_persen": "Retensi (%)",
    "konversi_tahap_sebelumnya_persen": "Konversi (%)",
    "dropoff_rate_persen": "Drop-Off (%)",
}


def _render_modern_table(
    df: pd.DataFrame,
    key_prefix: str,
    title: str,
    global_search: str = "",
    default_page_size: int = 8,
) -> None:
    """Render a modern table with search, sorting, pagination, status badges, and row actions."""
    with st.container(border=True):
        col_title, col_sort, col_dir, col_size = st.columns([2.0, 1.4, 1.05, 0.85])
        with col_title:
            st.markdown(f"**{title}**")

        filtered_df = df.copy()
        if global_search.strip():
            mask = filtered_df.astype(str).apply(
                lambda col: col.str.contains(global_search.strip(), case=False, na=False)
            )
            filtered_df = filtered_df[mask.any(axis=1)]

        if filtered_df.empty:
            st.info(f"Tidak ada baris yang cocok dengan pencarian '{global_search}'.")
            return

        with col_sort:
            sort_col = st.selectbox(
                "Urutkan kolom",
                options=list(filtered_df.columns),
                key=f"{key_prefix}_sort_col",
                label_visibility="collapsed",
            )
        with col_dir:
            sort_asc = st.selectbox(
                "Arah",
                options=["ASC ↑", "DESC ↓"],
                key=f"{key_prefix}_sort_dir",
                label_visibility="collapsed",
            ) == "ASC ↑"
        with col_size:
            page_size = st.selectbox(
                "Baris",
                options=[5, 8, 12, 24],
                index=[5, 8, 12, 24].index(default_page_size)
                if default_page_size in (5, 8, 12, 24)
                else 1,
                key=f"{key_prefix}_page_size",
                label_visibility="collapsed",
            )

        sorted_df = filtered_df.sort_values(by=sort_col, ascending=sort_asc, kind="mergesort")
        total_rows = len(sorted_df)
        total_pages = max(1, (total_rows + page_size - 1) // page_size)

        page_state_key = f"{key_prefix}_page_num"
        if page_state_key not in st.session_state:
            st.session_state[page_state_key] = 1
        current_page = min(max(1, int(st.session_state[page_state_key])), total_pages)
        st.session_state[page_state_key] = current_page

        start_idx = (current_page - 1) * page_size
        page_df = sorted_df.iloc[start_idx : start_idx + page_size].reset_index(drop=True)

        headers_html = "".join(
            f"<th>{html.escape(TABLE_HEADER_LABELS.get(str(col), str(col).replace('_', ' ')))}</th>"
            for col in page_df.columns
        )
        rows_html = []
        for row in page_df.itertuples(index=False, name=None):
            cells = "".join(
                f"<td>{_format_cell_badge(col, val)}</td>"
                for col, val in zip(page_df.columns, row)
            )
            rows_html.append(f"<tr>{cells}</tr>")

        st.markdown(
            f"""
            <div class="modern-table-wrap" role="region" aria-label="{html.escape(title)}">
                <table class="modern-table">
                    <thead><tr>{headers_html}</tr></thead>
                    <tbody>{"".join(rows_html)}</tbody>
                </table>
            </div>
            """,
            unsafe_allow_html=True,
        )

        p_prev, p_info, p_next, p_row_sel, p_action, p_csv = st.columns(
            [0.68, 1.32, 0.68, 1.24, 1.02, 1.08]
        )
        with p_prev:
            if st.button(
                "← Prev",
                key=f"{key_prefix}_prev",
                disabled=current_page <= 1,
                use_container_width=True,
            ):
                st.session_state[page_state_key] = current_page - 1
                st.rerun()
        with p_info:
            st.markdown(
                f'<div style="display:flex;align-items:center;justify-content:center;'
                f'min-height:44px;font-size:0.78rem;color:var(--text-muted);'
                f'white-space:nowrap;font-variant-numeric:tabular-nums;">'
                f"Hal {current_page} / {total_pages} ({total_rows} baris)</div>",
                unsafe_allow_html=True,
            )
        with p_next:
            if st.button(
                "Next →",
                key=f"{key_prefix}_next",
                disabled=current_page >= total_pages,
                use_container_width=True,
            ):
                st.session_state[page_state_key] = current_page + 1
                st.rerun()
        with p_row_sel:
            row_labels = [
                f"Baris #{start_idx + i + 1}: {page_df.iloc[i, 0]}"
                for i in range(len(page_df))
            ]
            selected_row_label = st.selectbox(
                "Pilih baris untuk aksi",
                options=row_labels,
                key=f"{key_prefix}_row_pick",
                label_visibility="collapsed",
            )
            selected_idx = row_labels.index(selected_row_label)
        with p_action:
            row_dict = page_df.iloc[selected_idx].to_dict()
            st.download_button(
                "⬇️ Baris JSON",
                data=json.dumps(row_dict, indent=2, default=str),
                file_name=f"{key_prefix}_row_{start_idx + selected_idx + 1}.json",
                mime="application/json",
                key=f"{key_prefix}_dl_row",
                use_container_width=True,
            )
        with p_csv:
            st.download_button(
                "📥 Ekspor CSV",
                data=sorted_df.to_csv(index=False).encode("utf-8"),
                file_name=f"{key_prefix}_full.csv",
                mime="text/csv",
                key=f"{key_prefix}_dl_csv",
                use_container_width=True,
            )


def _render_top_bar(
    active_page: str,
    theme_mode: str,
    status: ConnectionStatus,
    is_csv_override: bool,
    tables: dict[str, pd.DataFrame],
) -> str:
    """Render Flux-style utility profile bar, pill search, controls, and hero overview header."""
    page_label = PAGE_LABELS.get(active_page, "Conversion Funnel")
    if is_csv_override:
        pill_html = (
            '<span class="status-pill status-pill-primary">'
            '<span class="status-dot" style="background-color: #181A1C;"></span>'
            "Preview: Uploaded CSV</span>"
        )
    elif status.is_connected:
        pill_html = (
            '<span class="status-pill status-pill-success">'
            '<span class="status-dot" style="background-color: #181A1C;"></span>'
            "Connected: PostgreSQL/Supabase</span>"
        )
    else:
        pill_html = (
            '<span class="status-pill status-pill-warning">'
            '<span class="status-dot" style="background-color: var(--warning);"></span>'
            "Fallback Mode</span>"
        )

    col_profile, col_search, col_notif, col_theme, col_user = st.columns(
        [2.05, 2.35, 0.78, 0.88, 1.0]
    )
    with col_profile:
        st.markdown(
            """
            <div class="flux-profile-pill">
                <div class="flux-avatar">K2</div>
                <div>
                    <div class="flux-profile-name">Kelompok 2 &bull; Big Data</div>
                    <div class="flux-profile-sub">clickstreamspark-funnel &bull; REES46</div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with col_search:
        search_query = st.text_input(
            "Pencarian global",
            key="global_search_input",
            placeholder="🔍 Saring baris tabel (mis. S5, OOM, Purchase)...",
            label_visibility="collapsed",
        )
    with col_notif:
        with st.popover("🔔", use_container_width=True):
            st.markdown("**Notifikasi Pipeline**")
            funnel_df = tables["funnel_summary"]
            if len(funnel_df) >= 2:
                st.warning(
                    f"Bottleneck `View → Cart`: drop-off **{float(funnel_df.iloc[1]['dropoff_rate_persen']):.2f}%**"
                )
            oom_count = int(
                tables["benchmark_metrics"]["pandas_status"]
                .astype(str)
                .str.contains("OOM", case=False, na=False)
                .sum()
            )
            if oom_count > 0:
                st.error(f"Pandas OOM terdeteksi pada **{oom_count}** skenario skala penuh.")
            st.info(status.detail)

    with col_theme:
        toggle_label = "🌙 Dark" if theme_mode == "light" else "☀️ Light"
        if st.button(
            toggle_label,
            key="btn_theme_toggle",
            help="Ganti tema Light / Dark",
            use_container_width=True,
        ):
            new_theme = "dark" if theme_mode == "light" else "light"
            st.session_state["theme_mode"] = new_theme
            st.session_state["theme_synced"] = True
            st.query_params["theme"] = new_theme
            st.toast(f"Tema diubah ke mode {new_theme.capitalize()}.", icon="🎨")
            st.rerun()

    with col_user:
        with st.popover("⚙️ Menu", use_container_width=True):
            st.markdown("**Data & BI Workspace**")
            st.caption("Apache PySpark + Supabase Serving")
            if st.button("🔄 Refresh Cache", key="usr_refresh_cache", use_container_width=True):
                clear_query_cache()
                st.toast("Cache kueri PostgreSQL berhasil dibersihkan.", icon="✅")
                st.rerun()
            if is_csv_override and st.button(
                "↩️ Keluar Preview CSV", key="usr_exit_csv", use_container_width=True
            ):
                st.session_state.pop("uploaded_tables_override", None)
                st.toast("Kembali ke sumber data utama.", icon="ℹ️")
                st.rerun()

    st.markdown(
        f"""
        <header class="flux-hero-header" role="banner" aria-label="Header Analitik Utama">
            <div>
                <h1 class="flux-hero-title">{html.escape(page_label)} Overview</h1>
                <p class="flux-hero-subtitle">
                    Pipeline Reduce-then-Render &bull; 42.45M Valid Events &bull; Apache PySpark AQE
                </p>
            </div>
            <div class="flux-hero-meta">
                <span class="flux-date-pill">📅 Oct 2019 &bull; UTC+3</span>
                {pill_html}
            </div>
        </header>
        """,
        unsafe_allow_html=True,
    )

    return search_query


def _render_sidebar_and_mobile_nav(
    status: ConnectionStatus,
    available_scenarios: list[str],
    theme_mode: str,
) -> tuple[str, list[str]]:
    """Render Flux dark carbon sidebar with white/lime active pill and bottom telemetry card."""
    qp_page = st.query_params.get("page")
    if "active_page" not in st.session_state:
        st.session_state["active_page"] = qp_page if qp_page in PAGE_KEYS else "funnel"
    elif qp_page in PAGE_KEYS and qp_page != st.session_state.get("last_qp_page"):
        st.session_state["active_page"] = qp_page
    st.session_state["last_qp_page"] = qp_page

    with st.sidebar:
        st.markdown(
            """
            <div class="flux-sidebar-brand">
                <div class="flux-brand-mark">⚡</div>
                <div>
                    <div class="flux-brand-title">clickstream</div>
                    <div class="flux-brand-sub">REES46 &bull; Spark BI</div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

        for key, icon, label in PAGES:
            is_active = st.session_state["active_page"] == key
            if st.button(
                f"{icon}  {label}",
                key=f"nav_{key}",
                type="primary" if is_active else "secondary",
                use_container_width=True,
            ):
                st.session_state["active_page"] = key
                st.query_params["page"] = key
                st.rerun()

        status_short = "Live PostgreSQL" if status.is_connected else "Fallback Mode"
        st.markdown(
            f"""
            <div class="flux-sidebar-lime-card">
                <div class="flux-lime-title">Reduce-then-Render</div>
                <div class="flux-lime-desc">
                    42.45M baris REES46 direduksi oleh Apache PySpark AQE ke 6 tabel Supabase.
                </div>
                <span class="flux-lime-badge">● {html.escape(status_short)}</span>
            </div>
            """,
            unsafe_allow_html=True,
        )

        if not status.is_connected:
            if st.button("🔁 Retry PostgreSQL", key="sb_retry_db", use_container_width=True):
                clear_query_cache()
                st.session_state["force_fallback_toggle"] = False
                st.toast("Mencoba ulang koneksi ke PostgreSQL...", icon="🔄")
                st.rerun()

        st.toggle(
            "Mode Fallback Lokal",
            key="force_fallback_toggle",
            help="Gunakan seed deterministik lokal tanpa kueri PostgreSQL.",
        )

        st.divider()
        selected_scenarios = st.multiselect(
            "Filter Skenario (S1–S5):",
            options=available_scenarios,
            default=available_scenarios,
        )

    active_page = str(st.session_state["active_page"])
    mobile_links = []
    for key, icon, label in PAGES:
        short = label.split()[0]
        active_cls = "active" if key == active_page else ""
        mobile_links.append(
            f'<a class="mobile-nav-item {active_cls}" href="?page={key}&theme={theme_mode}" '
            f'target="_self" aria-label="{html.escape(label)}">'
            f'<span>{icon}</span><span>{html.escape(short)}</span></a>'
        )
    st.markdown(
        f'<nav class="mobile-bottom-nav" aria-label="Navigasi Mobile">{"".join(mobile_links)}</nav>',
        unsafe_allow_html=True,
    )

    return active_page, selected_scenarios


TOP_NAV_SHORT_LABELS: dict[str, str] = {
    "funnel": "Funnel",
    "temporal": "Temporal",
    "benchmark": "Benchmark",
    "sampling_ml": "Sampling & ML",
    "csv_sync": "CSV / DB",
}


def _render_main_nav_bar(active_page: str) -> None:
    """Render quick horizontal page-switcher pills in main content area."""
    nav_cols = st.columns(len(PAGES))
    for col, (key, icon, _label) in zip(nav_cols, PAGES):
        is_active = key == active_page
        short_label = TOP_NAV_SHORT_LABELS.get(key, _label)
        with col:
            if st.button(
                f"{icon} {short_label}",
                key=f"top_nav_{key}",
                type="primary" if is_active else "secondary",
                use_container_width=True,
            ):
                if not is_active:
                    st.session_state["active_page"] = key
                    st.query_params["page"] = key
                    st.rerun()


def _render_kpi_strip(tables: dict[str, pd.DataFrame], theme_mode: str) -> None:
    """Render 4 Flux Bento KPI cards with icon circles, lime/lavender pills, and sparklines."""
    t = THEME_TOKENS[theme_mode]
    funnel_df = tables["funnel_summary"].reset_index(drop=True)
    hourly_df = tables["hourly_conversion"].sort_values("local_hour")
    bench_df = tables["benchmark_metrics"].sort_values("jumlah_baris")
    ml_df = tables["ml_evaluation"]

    view_row = funnel_df[funnel_df["tahap_funnel"].str.contains("View", case=False, na=False)]
    purchase_row = funnel_df[
        funnel_df["tahap_funnel"].str.contains("Purchase", case=False, na=False)
    ]
    view_sessions = (
        int(view_row.iloc[0]["jumlah_sesi_unik"])
        if not view_row.empty
        else int(funnel_df.iloc[0]["jumlah_sesi_unik"])
    )
    purchase_sessions = (
        int(purchase_row.iloc[0]["jumlah_sesi_unik"])
        if not purchase_row.empty
        else int(funnel_df.iloc[-1]["jumlah_sesi_unik"])
    )
    total_valid_sessions = view_sessions
    if not ml_df.empty and pd.notna(ml_df.iloc[0]["total_sessions"]):
        total_valid_sessions = max(view_sessions, int(ml_df.iloc[0]["total_sessions"]))

    overall_cvr = (purchase_sessions / view_sessions * 100.0) if view_sessions > 0 else 0.0
    cart_conv = (
        float(funnel_df.iloc[1]["konversi_tahap_sebelumnya_persen"])
        if len(funnel_df) >= 2
        else 0.0
    )
    purch_step_conv = (
        float(funnel_df.iloc[2]["konversi_tahap_sebelumnya_persen"])
        if len(funnel_df) >= 3
        else 0.0
    )

    spark_sessions = _build_sparkline_svg(
        bench_df["jumlah_baris"].astype(float).tolist(), t["lavender"]
    )
    spark_views = _build_sparkline_svg(
        hourly_df["views"].astype(float).tolist(), t["carbon"]
    )
    spark_purchases = _build_sparkline_svg(
        hourly_df["purchases"].astype(float).tolist(), t["lime_chart"]
    )
    spark_cvr = _build_sparkline_svg(
        hourly_df["cvr_pct"].astype(float).tolist(), t["success"]
    )

    st.markdown(
        f"""
        <section class="kpi-grid" aria-label="Ringkasan Metrik Utama">
            <div class="kpi-card">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">👥</span>
                        <span class="kpi-label">Valid Sessions</span>
                    </div>
                    <span class="bento-more">⋮</span>
                </div>
                <div class="kpi-main-row">
                    <div class="kpi-value">{total_valid_sessions:,}</div>
                    <span class="kpi-trend kpi-trend-lime">+100%</span>
                </div>
                <div class="kpi-footer-row">
                    <span class="kpi-subcaption">42.45M event valid</span>
                    {spark_sessions}
                </div>
            </div>
            <div class="kpi-card">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">👁️</span>
                        <span class="kpi-label">View Sessions</span>
                    </div>
                    <span class="bento-more">⋮</span>
                </div>
                <div class="kpi-main-row">
                    <div class="kpi-value">{view_sessions:,}</div>
                    <span class="kpi-trend kpi-trend-lavender">{view_sessions / total_valid_sessions * 100:.2f}%</span>
                </div>
                <div class="kpi-footer-row">
                    <span class="kpi-subcaption">Tahap 1 &bull; Product View</span>
                    {spark_views}
                </div>
            </div>
            <div class="kpi-card">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">🛒</span>
                        <span class="kpi-label">Purchase Sessions</span>
                    </div>
                    <span class="bento-more">⋮</span>
                </div>
                <div class="kpi-main-row">
                    <div class="kpi-value">{purchase_sessions:,}</div>
                    <span class="kpi-trend kpi-trend-lime">+{purch_step_conv:.1f}% Cart</span>
                </div>
                <div class="kpi-footer-row">
                    <span class="kpi-subcaption">Tahap 3 &bull; Completed Order</span>
                    {spark_purchases}
                </div>
            </div>
            <div class="kpi-card">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">⚡</span>
                        <span class="kpi-label">Conversion Rate</span>
                    </div>
                    <span class="bento-more">⋮</span>
                </div>
                <div class="kpi-main-row">
                    <div class="kpi-value">{overall_cvr:.2f}%</div>
                    <span class="kpi-trend kpi-trend-down">▼ {100.0 - cart_conv:.1f}% V→C</span>
                </div>
                <div class="kpi-footer-row">
                    <span class="kpi-subcaption">Strict View → Purchase</span>
                    {spark_cvr}
                </div>
            </div>
        </section>
        """,
        unsafe_allow_html=True,
    )


def _render_flux_bento_hero(
    funnel_df: pd.DataFrame,
    hourly_df: pd.DataFrame | None,
    bench_df: pd.DataFrame | None,
    theme_mode: str,
) -> None:
    """Render Flux-inspired Bento overview grid with proportional bubbles, dot matrix, and dark spotlight."""
    t = THEME_TOKENS[theme_mode]
    ordered_f = funnel_df.reset_index(drop=True)
    if len(ordered_f) < 3:
        return

    view_cnt = int(ordered_f.iloc[0]["jumlah_sesi_unik"])
    cart_cnt = int(ordered_f.iloc[1]["jumlah_sesi_unik"])
    purch_cnt = int(ordered_f.iloc[2]["jumlah_sesi_unik"])

    view_ret = float(ordered_f.iloc[0]["retensi_kumulatif_persen"])
    cart_ret = float(ordered_f.iloc[1]["retensi_kumulatif_persen"])
    purch_ret = float(ordered_f.iloc[2]["retensi_kumulatif_persen"])
    checkout_rate = float(ordered_f.iloc[2]["konversi_tahap_sebelumnya_persen"])
    view_drop = float(ordered_f.iloc[1]["dropoff_rate_persen"])

    def _compact_num(val: int) -> str:
        if val >= 1_000_000:
            return f"{val / 1_000_000:.2f}M"
        if val >= 1_000:
            return f"{val / 1_000:.0f}K"
        return str(val)

    # Overlapping proportional circles SVG (inspired by Flux Energy Used card)
    bubble_svg = (
        '<svg viewBox="0 0 320 215" width="100%" style="max-height:210px;display:block;margin:4px auto;" aria-hidden="true">'
        f'<circle cx="112" cy="102" r="82" fill="{t["lavender"]}" />'
        f'<text x="112" y="98" text-anchor="middle" fill="#181A1C" font-size="23" font-weight="800">{_compact_num(view_cnt)}</text>'
        f'<text x="112" y="118" text-anchor="middle" fill="#181A1C" font-size="11" font-weight="600">View Sesi</text>'
        f'<circle cx="222" cy="96" r="56" fill="#202226" stroke="{t["card"]}" stroke-width="4" />'
        f'<text x="222" y="93" text-anchor="middle" fill="#FFFFFF" font-size="18" font-weight="800">{_compact_num(cart_cnt)}</text>'
        f'<text x="222" y="110" text-anchor="middle" fill="#D1D5DB" font-size="10.5" font-weight="600">Add to Cart</text>'
        f'<circle cx="174" cy="162" r="44" fill="{t["lime"]}" stroke="{t["card"]}" stroke-width="4" />'
        f'<text x="174" y="160" text-anchor="middle" fill="#181A1C" font-size="16" font-weight="800">{_compact_num(purch_cnt)}</text>'
        f'<text x="174" y="176" text-anchor="middle" fill="#181A1C" font-size="10" font-weight="700">Purchase</text>'
        "</svg>"
    )

    # 24h CVR Dot-Matrix SVG (inspired by Flux Wellness Index card)
    dot_cols: list[float] = []
    peak_cvr_val = 0.0
    if hourly_df is not None and not hourly_df.empty:
        h_sorted = hourly_df.sort_values("local_hour")
        cvr_vals = h_sorted["cvr_pct"].astype(float).tolist()
        peak_cvr_val = max(cvr_vals) if cvr_vals else 0.0
        # Group 24 hours into 10 visual columns
        step = max(1, len(cvr_vals) // 10)
        for i in range(0, len(cvr_vals), step):
            dot_cols.append(sum(cvr_vals[i : i + step]) / len(cvr_vals[i : i + step]))
        dot_cols = dot_cols[:10]
    else:
        dot_cols = [0.6, 0.7, 0.8, 0.5, 0.9, 1.0, 0.75, 0.85, 0.7, 0.8]

    d_min = min(dot_cols) if dot_cols else 0.0
    d_max = max(dot_cols) if dot_cols else 1.0
    d_span = (d_max - d_min) if d_max != d_min else 1.0
    dots_svg_items: list[str] = []
    for c_idx, val in enumerate(dot_cols):
        norm = (val - d_min) / d_span
        active_rows = max(1, min(5, int(round(1 + norm * 4))))
        cx = 16 + c_idx * 22
        for r_idx in range(5):
            cy = 74 - r_idx * 15
            if r_idx < active_rows:
                opacity = 0.35 + (r_idx / 4.0) * 0.65
                fill = t["lime"] if (active_rows == 5 and r_idx == 4) else t["lavender"]
                dots_svg_items.append(
                    f'<circle cx="{cx}" cy="{cy}" r="5.2" fill="{fill}" fill-opacity="{opacity:.2f}" />'
                )
            else:
                dots_svg_items.append(
                    f'<circle cx="{cx}" cy="{cy}" r="5.2" fill="{t["border"]}" fill-opacity="0.45" />'
                )
    dot_matrix_svg = (
        '<svg viewBox="0 0 230 86" width="100%" style="max-height:86px;display:block;" aria-hidden="true">'
        + "".join(dots_svg_items)
        + "</svg>"
    )

    # Dark Spotlight Compute Pill Bars (inspired by Flux Sleep Analysis card)
    spark_s5_time = "521.2s"
    spark_s5_ram = "5.26 GB"
    bars_svg_items: list[str] = []
    if bench_df is not None and not bench_df.empty:
        b_sorted = bench_df.sort_values("jumlah_baris").tail(5)
        s5_row = b_sorted.iloc[-1]
        spark_s5_time = f"{float(s5_row['pyspark_time_s']):.1f}s"
        spark_s5_ram = f"{float(s5_row['pyspark_peak_ram_gb']):.2f} GB"
        times = b_sorted["pyspark_time_s"].astype(float).tolist()
        labels = b_sorted["skenario"].astype(str).tolist()
        max_t = max(times) if max(times) > 0 else 1.0
        for idx, (lbl, t_val) in enumerate(zip(labels, times)):
            bx = 22 + idx * 78
            bar_h = max(24, int((t_val / max_t) * 78))
            by = 92 - bar_h
            is_last = idx == len(times) - 1
            is_prev = idx == len(times) - 2
            fill_col = "#D2F161" if is_last else ("#B4A5F8" if is_prev else "#32363C")
            txt_col = "#D2F161" if is_last else "#9CA3AF"
            short_lbl = lbl.split()[0]
            bars_svg_items.append(
                f'<rect x="{bx}" y="12" width="44" height="80" rx="14" fill="rgba(255,255,255,0.05)" />'
                f'<rect x="{bx}" y="{by}" width="44" height="{bar_h}" rx="14" fill="{fill_col}" />'
                f'<text x="{bx + 22}" y="110" text-anchor="middle" fill="{txt_col}" font-size="11" font-weight="700">{html.escape(short_lbl)}</text>'
            )
    spotlight_svg = (
        '<svg viewBox="0 0 410 118" width="100%" style="max-height:118px;display:block;" aria-hidden="true">'
        + "".join(bars_svg_items)
        + "</svg>"
    )

    col_bento_l, col_bento_r = st.columns([1.05, 1.25])
    with col_bento_l:
        st.markdown(
            f"""
            <div class="bento-card">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">🔥</span>
                        <span class="kpi-label">Funnel Volume Flow</span>
                    </div>
                    <span class="bento-more">⋮</span>
                </div>
                <div class="kpi-main-row">
                    <div class="kpi-value">{_compact_num(view_cnt)}</div>
                    <span class="kpi-trend kpi-trend-lime">+{purch_ret:.2f}% End-to-End</span>
                </div>
                {bubble_svg}
                <div class="bento-progress-list">
                    <div>
                        <div class="bento-progress-head">
                            <span class="bento-progress-pct">{view_ret:.2f}%</span>
                            <span class="bento-progress-name">View Stage <span style="color:{t["lavender"]};">●</span></span>
                        </div>
                        <div class="bento-progress-track">
                            <div class="bento-progress-fill" style="width:100%;background:{t["lavender"]};"></div>
                        </div>
                    </div>
                    <div>
                        <div class="bento-progress-head">
                            <span class="bento-progress-pct">{cart_ret:.2f}%</span>
                            <span class="bento-progress-name">Add to Cart <span style="color:{t["carbon"]};">●</span></span>
                        </div>
                        <div class="bento-progress-track">
                            <div class="bento-progress-fill" style="width:{max(6.0, cart_ret):.2f}%;background:{t["carbon"]};"></div>
                        </div>
                    </div>
                    <div>
                        <div class="bento-progress-head">
                            <span class="bento-progress-pct">{purch_ret:.2f}%</span>
                            <span class="bento-progress-name">Purchase <span style="color:{t["lime_chart"]};">●</span></span>
                        </div>
                        <div class="bento-progress-track">
                            <div class="bento-progress-fill" style="width:{max(4.0, purch_ret):.2f}%;background:{t["lime"]};"></div>
                        </div>
                    </div>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col_bento_r:
        sub_l, sub_r = st.columns([1.0, 1.08])
        with sub_l:
            st.markdown(
                f"""
                <div style="display:flex;flex-direction:column;gap:14px;height:100%;">
                    <div class="bento-card" style="padding:16px 20px;gap:8px;">
                        <div class="kpi-top-row">
                            <div class="kpi-icon-title">
                                <span class="bento-icon-circle">🎯</span>
                                <span class="kpi-label">Cart → Purchase</span>
                            </div>
                        </div>
                        <div class="kpi-footer-row" style="align-items:baseline;gap:10px;">
                            <div class="kpi-value" style="font-size:1.55rem;">{checkout_rate:.2f}%</div>
                            <span class="kpi-subcaption" style="white-space:nowrap;">Checkout</span>
                        </div>
                    </div>
                    <div class="bento-card" style="padding:16px 20px;gap:8px;">
                        <div class="kpi-top-row">
                            <div class="kpi-icon-title">
                                <span class="bento-icon-circle">⚠️</span>
                                <span class="kpi-label">Drop View → Cart</span>
                            </div>
                        </div>
                        <div class="kpi-footer-row" style="align-items:baseline;gap:10px;">
                            <div class="kpi-value" style="font-size:1.55rem;color:var(--error);">{view_drop:.2f}%</div>
                            <span class="kpi-subcaption" style="white-space:nowrap;">Bottleneck</span>
                        </div>
                    </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with sub_r:
            st.markdown(
                f"""
                <div class="bento-card" style="padding:16px 18px;gap:10px;">
                    <div class="kpi-top-row">
                        <div class="kpi-icon-title">
                            <span class="bento-icon-circle">%</span>
                            <span class="kpi-label">Hourly CVR Matrix</span>
                        </div>
                        <span class="bento-more">⋮</span>
                    </div>
                    <div class="kpi-main-row">
                        <div class="kpi-value">{peak_cvr_val:.2f}%</div>
                        <span class="kpi-trend kpi-trend-lime">Peak CVR</span>
                    </div>
                    {dot_matrix_svg}
                </div>
                """,
                unsafe_allow_html=True,
            )

        st.markdown(
            f"""
            <div class="bento-card-dark" style="margin-top:14px;">
                <div class="kpi-top-row">
                    <div class="kpi-icon-title">
                        <span class="bento-icon-circle">⚡</span>
                        <span class="kpi-label" style="color:#FFFFFF;">Spark Compute Spotlight</span>
                    </div>
                    <span class="flux-date-pill" style="background:rgba(255,255,255,0.08);border-color:rgba(255,255,255,0.12);color:#F8FAFC;">S1–S5 Scaling</span>
                </div>
                <div class="bento-spotlight-metrics">
                    <div class="bento-pill-stat">
                        <span class="bento-vbar" style="background:#D2F161;"></span>
                        <div>
                            <div style="font-size:1.35rem;font-weight:800;line-height:1.1;color:#FFFFFF;">{spark_s5_time}</div>
                            <div style="font-size:0.74rem;color:#9CA3AF;">PySpark Full 42.4M</div>
                        </div>
                    </div>
                    <div class="bento-pill-stat">
                        <span class="bento-vbar" style="background:#B4A5F8;"></span>
                        <div>
                            <div style="font-size:1.35rem;font-weight:800;line-height:1.1;color:#FFFFFF;">{spark_s5_ram}</div>
                            <div style="font-size:0.74rem;color:#9CA3AF;">Peak RAM (vs 12.67 GB)</div>
                        </div>
                    </div>
                </div>
                {spotlight_svg}
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown('<div style="height:14px;"></div>', unsafe_allow_html=True)


def _render_funnel_page(
    funnel_df: pd.DataFrame,
    theme_mode: str,
    global_search: str,
    hourly_df: pd.DataFrame | None = None,
    bench_df: pd.DataFrame | None = None,
) -> None:
    """Render Screen 1: Flux Bento Overview, Conversion Funnel & Drop-Off Diagnostics."""
    if funnel_df.empty:
        st.info("Data funnel konversi tidak tersedia.")
        return

    _render_flux_bento_hero(funnel_df, hourly_df, bench_df, theme_mode)

    t = THEME_TOKENS[theme_mode]
    col_left, col_right = st.columns([1.15, 1.0])

    with col_left:
        with st.container(border=True):
            _render_chart_title(
                "Strict Sequential Conversion Funnel (View → Cart → Purchase)"
            )
            short_funnel_y = [
                str(s).split(" (")[0].strip() for s in funnel_df["tahap_funnel"]
            ]
            funnel_positions = [
                "inside" if idx == 0 else "outside" for idx in range(len(funnel_df))
            ]
            funnel_fig = go.Figure(
                go.Funnel(
                    y=short_funnel_y,
                    x=funnel_df["jumlah_sesi_unik"],
                    text=[
                        f"{int(r.jumlah_sesi_unik):,} ({r.retensi_kumulatif_persen:.2f}%)"
                        for r in funnel_df.itertuples(index=False)
                    ],
                    textinfo="text",
                    textposition=funnel_positions,
                    insidetextfont=dict(color="#181A1C", size=12),
                    outsidetextfont=dict(color=t["text"], size=11.5),
                    marker=dict(color=[t["lavender"], t["carbon"], t["lime_chart"]]),
                    connector=dict(line=dict(color=t["border"], width=1.5)),
                )
            )
            _apply_plotly_theme(
                funnel_fig,
                theme_mode,
                xaxis_title="Jumlah Sesi Unik",
                height=360,
                hovermode="closest",
            )
            funnel_fig.update_layout(showlegend=False, margin=dict(l=12, r=28, t=16, b=48))
            st.plotly_chart(funnel_fig, use_container_width=True, config=PLOTLY_CONFIG)

            if len(funnel_df) >= 3:
                _render_takeaway_card(
                    "Executive Takeaway — Retensi Funnel Sekuensial",
                    (
                        f"Dari <b>{int(funnel_df.iloc[0]['jumlah_sesi_unik']):,}</b> sesi pada tahap <i>View</i>, "
                        f"<b>{int(funnel_df.iloc[2]['jumlah_sesi_unik']):,}</b> sesi menyelesaikan pembelian berurutan "
                        f"(retensi kumulatif <b>{float(funnel_df.iloc[2]['retensi_kumulatif_persen']):.2f}%</b>)."
                    ),
                )

    with col_right:
        with st.container(border=True):
            _render_chart_title("Perbandingan Konversi Tahap vs. Tingkat Drop-Off (%)")
            short_stages = [
                str(s).split(" (")[0].strip() for s in funnel_df["tahap_funnel"]
            ]
            rate_fig = go.Figure()
            rate_fig.add_trace(
                go.Bar(
                    name="Konversi Tahap (%)",
                    x=short_stages,
                    y=funnel_df["konversi_tahap_sebelumnya_persen"],
                    marker_color=t["lime_chart"],
                    text=funnel_df["konversi_tahap_sebelumnya_persen"].map(
                        lambda v: f"{v:.1f}%"
                    ),
                    textposition="outside",
                    textfont=dict(size=10.5),
                )
            )
            rate_fig.add_trace(
                go.Bar(
                    name="Drop-Off Rate (%)",
                    x=short_stages,
                    y=funnel_df["dropoff_rate_persen"],
                    marker_color=t["error"],
                    text=funnel_df["dropoff_rate_persen"].map(lambda v: f"{v:.1f}%"),
                    textposition="outside",
                    textfont=dict(size=10.5),
                )
            )
            rate_fig.update_layout(barmode="group", bargap=0.28, bargroupgap=0.16)
            _apply_plotly_theme(
                rate_fig,
                theme_mode,
                xaxis_title="Tahap Funnel",
                yaxis_title="Persentase (%)",
                height=360,
            )
            rate_fig.update_xaxes(tickangle=0)
            rate_fig.update_yaxes(range=[0, 118])
            st.plotly_chart(rate_fig, use_container_width=True, config=PLOTLY_CONFIG)

            if len(funnel_df) >= 3:
                cart_drop = float(funnel_df.iloc[1]["dropoff_rate_persen"])
                cart_conv = float(funnel_df.iloc[1]["konversi_tahap_sebelumnya_persen"])
                purch_drop = float(funnel_df.iloc[2]["dropoff_rate_persen"])
                purch_conv = float(funnel_df.iloc[2]["konversi_tahap_sebelumnya_persen"])
                is_view_cart = cart_drop >= purch_drop
                _render_takeaway_card(
                    f"Bottleneck Utama: {'View → Cart' if is_view_cart else 'Cart → Purchase'}",
                    (
                        f"Drop-off tertinggi terjadi pada transisi <b>{'View → Cart' if is_view_cart else 'Cart → Purchase'}</b> "
                        f"(<b>{max(cart_drop, purch_drop):.2f}%</b>), sedangkan konversi checkout <i>Cart → Purchase</i> "
                        f"mencapai <b>{purch_conv:.2f}%</b> vs <i>View → Cart</i> <b>{cart_conv:.2f}%</b>."
                    ),
                    variant="error" if is_view_cart else "warning",
                )

    _render_modern_table(
        funnel_df,
        key_prefix="tbl_funnel",
        title="Ringkasan Tabular Conversion Funnel",
        global_search=global_search,
        default_page_size=5,
    )


def _render_temporal_page(
    hourly_df: pd.DataFrame,
    daily_df: pd.DataFrame,
    theme_mode: str,
    global_search: str,
) -> None:
    """Render Screen 2: Temporal Conversion Dynamics (UTC+3)."""
    if hourly_df.empty or daily_df.empty:
        st.info("Data temporal per jam atau per hari tidak tersedia.")
        return

    with st.container(border=True):
        f_col1, f_col2 = st.columns([1.4, 1.0])
        with f_col1:
            hour_min, hour_max = st.slider(
                "Filter Rentang Jam Lokal (UTC+3):",
                min_value=0,
                max_value=23,
                value=(0, 23),
                key="temporal_hour_slider",
            )
        with f_col2:
            day_segment = st.radio(
                "Filter Segmen Hari:",
                options=["Semua Hari", "Weekday (Senin–Jumat)", "Weekend (Sabtu–Minggu)"],
                horizontal=True,
                key="temporal_day_segment",
            )

    filtered_hourly = hourly_df[
        (hourly_df["local_hour"] >= hour_min) & (hourly_df["local_hour"] <= hour_max)
    ]
    if day_segment.startswith("Weekday"):
        filtered_daily = daily_df[
            daily_df["hari"].isin(["Senin", "Selasa", "Rabu", "Kamis", "Jumat"])
        ]
    elif day_segment.startswith("Weekend"):
        filtered_daily = daily_df[daily_df["hari"].isin(["Sabtu", "Minggu"])]
    else:
        filtered_daily = daily_df

    if filtered_hourly.empty or filtered_daily.empty:
        st.info("Tidak ada data temporal yang cocok dengan filter rentang jam/hari.")
        return

    t = THEME_TOKENS[theme_mode]
    top3_df = filtered_hourly.sort_values("cvr_pct", ascending=False).head(3)
    top3_hours = sorted(top3_df["local_hour"].astype(int).tolist())
    top3_str = ", ".join(f"{h:02d}:00" for h in top3_hours)
    busiest_hour = filtered_hourly.loc[filtered_hourly["purchases"].idxmax()]

    with st.container(border=True):
        _render_chart_title(
            f"Dinamika Transaksi & Conversion Rate per Jam ({hour_min:02d}:00–{hour_max:02d}:00 UTC+3)"
        )
        bar_colors = [
            t["lime_chart"] if int(h) in top3_hours else t["lavender"]
            for h in filtered_hourly["local_hour"]
        ]
        hourly_fig = make_subplots(specs=[[{"secondary_y": True}]])
        hourly_fig.add_trace(
            go.Bar(
                x=filtered_hourly["local_hour"],
                y=filtered_hourly["purchases"],
                name="Volume Transaksi (Purchases)",
                marker_color=bar_colors,
                opacity=0.92,
            ),
            secondary_y=False,
        )
        hourly_fig.add_trace(
            go.Scatter(
                x=filtered_hourly["local_hour"],
                y=filtered_hourly["cvr_pct"],
                name="Conversion Rate (CVR %)",
                mode="lines+markers",
                line=dict(color=t["carbon"], width=3),
                marker=dict(size=7, color=t["carbon"]),
            ),
            secondary_y=True,
        )

        peak_offsets = [(-62, -26), (0, -56), (62, -26)]
        for idx, peak_h in enumerate(top3_hours):
            peak_cvr = float(
                filtered_hourly.loc[filtered_hourly["local_hour"] == peak_h, "cvr_pct"].iloc[0]
            )
            ax_off, ay_off = peak_offsets[idx % len(peak_offsets)]
            hourly_fig.add_annotation(
                x=peak_h,
                y=peak_cvr,
                yref="y2",
                text=f"Peak {peak_h:02d}:00 ({peak_cvr:.2f}%)",
                showarrow=True,
                arrowhead=2,
                ax=ax_off,
                ay=ay_off,
                font=dict(size=11, color=t["lime_text"]),
                bgcolor=t["lime"],
                bordercolor=t["lime_chart"],
            )

        _apply_plotly_theme(
            hourly_fig,
            theme_mode,
            xaxis_title="Jam Lokal (UTC+3)",
            height=410,
        )
        hourly_fig.update_layout(
            margin=dict(l=16, r=16, t=72, b=48),
            legend=dict(
                title_text="",
                orientation="h",
                yanchor="bottom",
                y=1.06,
                xanchor="left",
                x=0.0,
            ),
        )
        hourly_fig.update_xaxes(dtick=1)
        hourly_fig.update_yaxes(
            title_text="Volume Transaksi",
            secondary_y=False,
            showgrid=True,
            gridcolor=t["grid"],
        )
        hourly_fig.update_yaxes(
            title_text="CVR (%)",
            secondary_y=True,
            showgrid=False,
            range=[
                float(filtered_hourly["cvr_pct"].min()) * 0.9,
                float(filtered_hourly["cvr_pct"].max()) * 1.2,
            ],
        )
        st.plotly_chart(hourly_fig, use_container_width=True, config=PLOTLY_CONFIG)

        _render_takeaway_card(
            "Executive Takeaway — Top 3 Peak Conversion Hours",
            (
                f"Tiga jam konversi tertinggi pada rentang terpilih terjadi pada <b>{top3_str} UTC+3</b> "
                f"(rata-rata CVR <b>{float(top3_df['cvr_pct'].mean()):.3f}%</b>). Puncak transaksi "
                f"berada di pukul <b>{int(busiest_hour['local_hour']):02d}:00</b> "
                f"(<b>{int(busiest_hour['purchases']):,}</b> transaksi); jadwalkan <i>flash sale</i> "
                "30 menit sebelum jendela jam puncak."
            ),
            variant="success",
        )

    ordered_daily = filtered_daily.sort_values("day_of_week_num")
    best_day = ordered_daily.loc[ordered_daily["cvr_pct"].idxmax()]

    with st.container(border=True):
        _render_chart_title(f"Pola Pembelian & Conversion Rate Mingguan ({day_segment})")
        daily_fig = make_subplots(specs=[[{"secondary_y": True}]])
        daily_fig.add_trace(
            go.Bar(
                x=ordered_daily["hari"],
                y=ordered_daily["purchases"],
                name="Volume Transaksi (Purchases)",
                marker_color=t["lavender"],
                opacity=0.92,
            ),
            secondary_y=False,
        )
        daily_fig.add_trace(
            go.Scatter(
                x=ordered_daily["hari"],
                y=ordered_daily["cvr_pct"],
                name="Conversion Rate (CVR %)",
                mode="lines+markers",
                line=dict(color=t["lime_chart"], width=3),
                marker=dict(size=8, color=t["lime_chart"]),
            ),
            secondary_y=True,
        )
        _apply_plotly_theme(
            daily_fig,
            theme_mode,
            xaxis_title="Hari (Lokal UTC+3)",
            height=350,
        )
        daily_fig.update_yaxes(
            title_text="Volume Transaksi",
            secondary_y=False,
            showgrid=True,
            gridcolor=t["grid"],
        )
        daily_fig.update_yaxes(title_text="CVR (%)", secondary_y=True, showgrid=False)
        st.plotly_chart(daily_fig, use_container_width=True, config=PLOTLY_CONFIG)

        _render_takeaway_card(
            "Executive Takeaway — Hari Konversi Terbaik",
            (
                f"Hari <b>{html.escape(str(best_day['hari']))}</b> mencatat efisiensi konversi tertinggi "
                f"(<b>{float(best_day['cvr_pct']):.3f}%</b>), menjadikannya target utama kampanye retargeting mingguan."
            ),
        )

    _render_modern_table(
        filtered_hourly,
        key_prefix="tbl_hourly",
        title="Data Konversi per Jam (UTC+3)",
        global_search=global_search,
        default_page_size=8,
    )


def _render_benchmark_page(
    bench_df: pd.DataFrame,
    theme_mode: str,
    global_search: str,
) -> None:
    """Render Screen 3: Distributed (PySpark) vs. Single-Node (Pandas) Compute Benchmark."""
    if bench_df.empty:
        st.info("Pilih minimal satu skenario pada filter sidebar untuk melihat benchmark.")
        return

    t = THEME_TOKENS[theme_mode]
    ordered = bench_df.sort_values("jumlah_baris")

    col_time, col_tasks = st.columns(2)
    with col_time:
        with st.container(border=True):
            _render_chart_title(
                "Waktu Eksekusi End-to-End: PySpark vs. Pandas (Median 3 Uji)"
            )
            time_fig = go.Figure()
            time_fig.add_trace(
                go.Bar(
                    name="PySpark (Distributed)",
                    x=ordered["skenario"],
                    y=ordered["pyspark_time_s"],
                    marker_color=t["lavender"],
                    text=ordered["pyspark_time_s"].map(lambda v: f"{v:.1f}s"),
                    textposition="outside",
                )
            )
            time_fig.add_trace(
                go.Bar(
                    name="Pandas (Single-Node)",
                    x=ordered["skenario"],
                    y=ordered["pandas_time_s"],
                    marker_color=t["warning"],
                    text=ordered["pandas_time_s"].map(
                        lambda v: f"{v:.1f}s" if pd.notna(v) else "OOM"
                    ),
                    textposition="outside",
                )
            )
            time_fig.update_layout(barmode="group")
            _apply_plotly_theme(
                time_fig,
                theme_mode,
                xaxis_title="Skenario Skala Dataset",
                yaxis_title="Waktu Eksekusi (Detik)",
                height=360,
            )
            max_time = float(
                max(
                    ordered["pyspark_time_s"].max(),
                    ordered["pandas_time_s"].fillna(0).max(),
                )
            )
            time_fig.update_yaxes(range=[0, max_time * 1.18])
            st.plotly_chart(time_fig, use_container_width=True, config=PLOTLY_CONFIG)

            max_row = ordered.iloc[-1]
            _render_takeaway_card(
                "Executive Takeaway — Skalabilitas Eksekusi",
                (
                    f"Pada skala <b>{int(max_row['jumlah_baris']):,}</b> baris, PySpark tuntas dalam "
                    f"<b>{float(max_row['pyspark_time_s']):.2f} detik</b> sementara Pandas gagal ({html.escape(str(max_row['pandas_status']))})."
                ),
            )

    with col_tasks:
        with st.container(border=True):
            _render_chart_title("Breakdown Latensi Sub-Tugas PySpark (T1 / T2 / T3)")
            tasks_fig = go.Figure()
            for col_name, label, color in (
                ("pyspark_t1_ingest_s", "T1 Ingest", t["lavender"]),
                ("pyspark_t2_funnel_s", "T2 Funnel", t["carbon"]),
                ("pyspark_t3_hourly_s", "T3 Hourly", t["lime_chart"]),
            ):
                tasks_fig.add_trace(
                    go.Bar(
                        name=label,
                        x=ordered["skenario"],
                        y=ordered[col_name],
                        marker_color=color,
                    )
                )
            tasks_fig.update_layout(barmode="stack")
            _apply_plotly_theme(
                tasks_fig,
                theme_mode,
                xaxis_title="Skenario Skala Dataset",
                yaxis_title="Latensi (Detik)",
                height=360,
            )
            st.plotly_chart(tasks_fig, use_container_width=True, config=PLOTLY_CONFIG)

            latest = ordered.iloc[-1]
            t1_share = (
                float(latest["pyspark_t1_ingest_s"]) / float(latest["pyspark_time_s"]) * 100.0
                if float(latest["pyspark_time_s"]) > 0
                else 0.0
            )
            _render_takeaway_card(
                "Executive Takeaway — Dominasi Biaya I/O",
                (
                    f"Tahap <b>T1 Ingest</b> menyumbang <b>{t1_share:.1f}%</b> total latensi; "
                    "agregasi funnel (T2) dan temporal (T3) berlangsung cepat via AQE."
                ),
            )

    col_tp, col_ram = st.columns(2)
    with col_tp:
        with st.container(border=True):
            _render_chart_title(
                "Throughput Pemrosesan (Baris / Detik) & Speedup Factor"
            )
            tp_fig = go.Figure()
            tp_fig.add_trace(
                go.Bar(
                    name="PySpark (Baris/Detik)",
                    x=ordered["skenario"],
                    y=ordered["pyspark_throughput_rows_s"],
                    marker_color=t["lavender"],
                    text=[
                        f"{r.pyspark_throughput_rows_s / 1000:.0f}K ({r.speedup_ratio})"
                        for r in ordered.itertuples(index=False)
                    ],
                    textposition="outside",
                    textfont=dict(size=10),
                )
            )
            tp_fig.add_trace(
                go.Bar(
                    name="Pandas (Baris/Detik)",
                    x=ordered["skenario"],
                    y=ordered["pandas_throughput_rows_s"],
                    marker_color=t["warning"],
                    text=ordered["pandas_throughput_rows_s"].map(
                        lambda v: f"{v / 1000:.0f}K" if pd.notna(v) else ""
                    ),
                    textposition="outside",
                    textfont=dict(size=10),
                )
            )
            tp_fig.update_layout(barmode="group")
            _apply_plotly_theme(
                tp_fig,
                theme_mode,
                xaxis_title="Skenario Skala Dataset",
                yaxis_title="Baris / Detik",
                height=370,
            )
            max_tp = float(
                max(
                    ordered["pyspark_throughput_rows_s"].max(),
                    ordered["pandas_throughput_rows_s"].fillna(0).max(),
                )
            )
            tp_fig.update_yaxes(range=[0, max_tp * 1.24])
            st.plotly_chart(tp_fig, use_container_width=True, config=PLOTLY_CONFIG)

            _render_takeaway_card(
                "Executive Takeaway — Efisiensi Throughput",
                (
                    f"Throughput PySpark meningkat dari <b>{float(ordered['pyspark_throughput_rows_s'].min()):,.0f}</b> "
                    f"menjadi <b>{float(ordered['pyspark_throughput_rows_s'].max()):,.0f} baris/detik</b> seiring bertambahnya skala data."
                ),
            )

    with col_ram:
        with st.container(border=True):
            _render_chart_title(
                "Peak RSS Memory (GB) vs. Batas Memori Sistem (OOM Ceiling)"
            )
            ram_fig = go.Figure()
            ram_fig.add_trace(
                go.Scatter(
                    name="PySpark Peak RSS (GB)",
                    x=ordered["skenario"],
                    y=ordered["pyspark_peak_ram_gb"],
                    mode="lines+markers",
                    line=dict(color=t["accent"], width=3),
                    marker=dict(size=9),
                    hovertemplate="%{x}<br>PySpark Peak RAM: %{y:.2f} GB<extra></extra>",
                )
            )
            ram_fig.add_trace(
                go.Scatter(
                    name="Pandas Peak RSS (GB)",
                    x=ordered["skenario"],
                    y=ordered["pandas_peak_ram_gb"],
                    mode="lines+markers",
                    line=dict(color=t["warning"], width=3, dash="dash"),
                    marker=dict(size=9),
                    hovertemplate="%{x}<br>Pandas Peak RAM: %{y:.2f} GB<extra></extra>",
                )
            )
            ram_fig.add_hline(
                y=SYSTEM_RAM_CEILING_GB,
                line_dash="dot",
                line_color=t["error"],
                annotation_text=f"Batas Sistem ({SYSTEM_RAM_CEILING_GB} GB)",
                annotation_position="top left",
                annotation_font=dict(color=t["error"], size=11),
            )

            oom_rows = ordered[
                ordered["pandas_status"].astype(str).str.contains("OOM", case=False, na=False)
            ]
            for oom_row in oom_rows.itertuples(index=False):
                if pd.notna(oom_row.pandas_peak_ram_gb):
                    ram_fig.add_annotation(
                        x=oom_row.skenario,
                        y=float(oom_row.pandas_peak_ram_gb),
                        text="Pandas OOM (Exit -9)",
                        showarrow=True,
                        arrowhead=2,
                        ay=-34,
                        font=dict(color=t["error_text"], size=11),
                        bgcolor=t["error_soft"],
                        bordercolor=t["error"],
                    )

            _apply_plotly_theme(
                ram_fig,
                theme_mode,
                xaxis_title="Skenario Skala Dataset",
                yaxis_title="Memori Puncak (GB)",
                height=370,
            )
            ram_fig.update_yaxes(range=[0, SYSTEM_RAM_CEILING_GB * 1.2])
            st.plotly_chart(ram_fig, use_container_width=True, config=PLOTLY_CONFIG)

            _render_takeaway_card(
                "Executive Takeaway — Batas Memori & OOM",
                (
                    f"PySpark bertahan pada <b>{float(ordered.iloc[-1]['pyspark_peak_ram_gb']):.2f} GB</b> "
                    f"di bawah batas <b>{SYSTEM_RAM_CEILING_GB} GB</b>, sedangkan Pandas kehabisan RAM."
                ),
                variant="error" if not oom_rows.empty else "default",
            )

    _render_modern_table(
        ordered,
        key_prefix="tbl_bench",
        title="Tabel Benchmark PySpark vs. Pandas",
        global_search=global_search,
        default_page_size=5,
    )


def _render_sampling_ml_page(
    sampling_df: pd.DataFrame,
    ml_df: pd.DataFrame,
    theme_mode: str,
    global_search: str,
) -> None:
    """Render Screen 4: Stratified Sampling Validation & Random Forest Evaluation."""
    t = THEME_TOKENS[theme_mode]

    if sampling_df.empty:
        st.info("Pilih skenario sampling pada filter sidebar.")
    else:
        ordered_sampling = sampling_df.sort_values("jumlah_baris_aktual")
        col_class, col_period = st.columns(2)

        with col_class:
            with st.container(border=True):
                _render_chart_title(
                    "Stabilitas Proporsi Kelas Event (View / Cart / Purchase)"
                )
                class_melted = ordered_sampling.melt(
                    id_vars=["skenario"],
                    value_vars=["view_pct", "cart_pct", "purchase_pct"],
                    var_name="Tipe",
                    value_name="Proporsi (%)",
                )
                class_melted["Tipe"] = class_melted["Tipe"].replace(
                    {
                        "view_pct": "View (%)",
                        "cart_pct": "Cart (%)",
                        "purchase_pct": "Purchase (%)",
                    }
                )
                class_fig = px.bar(
                    class_melted,
                    x="skenario",
                    y="Proporsi (%)",
                    color="Tipe",
                    barmode="stack",
                    color_discrete_sequence=[t["lavender"], t["warning"], t["lime_chart"]],
                )
                _apply_plotly_theme(
                    class_fig,
                    theme_mode,
                    xaxis_title="Skenario Stratified Sample",
                    yaxis_title="Proporsi (%)",
                    height=350,
                )
                class_fig.update_yaxes(range=[0, 105])
                st.plotly_chart(class_fig, use_container_width=True, config=PLOTLY_CONFIG)

                max_dev = float(
                    ordered_sampling["view_pct"].max() - ordered_sampling["view_pct"].min()
                )
                _render_takeaway_card(
                    "Executive Takeaway — Stabilitas Kelas",
                    (
                        f"Deviasi proporsi <i>View</i> antar sampel S1–S5 hanya <b>{max_dev:.3f}%</b>, "
                        "membuktikan stratified random sampling menjaga representativitas populasi."
                    ),
                    variant="success",
                )

        with col_period:
            with st.container(border=True):
                _render_chart_title(
                    "Keseragaman Temporal Oktober 2019 (Awal / Tengah / Akhir)"
                )
                period_melted = ordered_sampling.melt(
                    id_vars=["skenario"],
                    value_vars=["awal_bln_pct", "tengah_bln_pct", "akhir_bln_pct"],
                    var_name="Periode",
                    value_name="Proporsi (%)",
                )
                period_melted["Periode"] = period_melted["Periode"].replace(
                    {
                        "awal_bln_pct": "Awal (1–10)",
                        "tengah_bln_pct": "Tengah (11–20)",
                        "akhir_bln_pct": "Akhir (21–31)",
                    }
                )
                period_fig = px.bar(
                    period_melted,
                    x="skenario",
                    y="Proporsi (%)",
                    color="Periode",
                    barmode="stack",
                    color_discrete_sequence=[t["lavender"], t["carbon"], t["lime_chart"]],
                )
                _apply_plotly_theme(
                    period_fig,
                    theme_mode,
                    xaxis_title="Skenario Stratified Sample",
                    yaxis_title="Proporsi (%)",
                    height=350,
                )
                period_fig.update_yaxes(range=[0, 105])
                st.plotly_chart(period_fig, use_container_width=True, config=PLOTLY_CONFIG)

                _render_takeaway_card(
                    "Executive Takeaway — Keseragaman Temporal",
                    "Distribusi baris awal (~30.2%), tengah (~35.3%), dan akhir bulan (~34.5%) konsisten di seluruh skala.",
                )

        _render_modern_table(
            ordered_sampling,
            key_prefix="tbl_sampling",
            title="Tabel Validasi Stratified Sampling",
            global_search=global_search,
            default_page_size=5,
        )

    if not ml_df.empty:
        with st.container(border=True):
            summary = ml_df.iloc[0]
            _render_chart_title(
                f"Random Forest Feature Importance — {summary['model_name']} ({int(summary['total_sessions']):,} sesi)"
            )
            m1, m2, m3, m4, m5 = st.columns(5)
            m1.metric("ROC-AUC", f"{float(summary['roc_auc']):.4f}")
            m2.metric("Accuracy", f"{float(summary['accuracy']):.4f}")
            m3.metric("Weighted Precision", f"{float(summary['precision_weighted']):.4f}")
            m4.metric("Weighted Recall", f"{float(summary['recall_weighted']):.4f}")
            m5.metric("F1-Score", f"{float(summary['f1_score']):.4f}")

            sorted_ml = ml_df.sort_values("importance_score", ascending=True)
            ml_colors = [
                t["lime_chart"] if idx == len(sorted_ml) - 1 else t["lavender"]
                for idx in range(len(sorted_ml))
            ]
            feat_fig = go.Figure(
                go.Bar(
                    x=sorted_ml["importance_score"],
                    y=sorted_ml["feature_name"],
                    orientation="h",
                    marker_color=ml_colors,
                    text=sorted_ml["importance_score"].map(lambda v: f"{v:.4f}"),
                    textposition="outside",
                )
            )
            _apply_plotly_theme(
                feat_fig,
                theme_mode,
                xaxis_title="Importance Score",
                yaxis_title="Fitur Sesi",
                height=350,
                hovermode="y unified",
            )
            feat_fig.update_layout(showlegend=False, margin=dict(l=16, r=16, t=16, b=48))
            feat_fig.update_xaxes(range=[0, float(sorted_ml["importance_score"].max()) * 1.18])
            st.plotly_chart(feat_fig, use_container_width=True, config=PLOTLY_CONFIG)

            top_feat = ml_df.sort_values("importance_score", ascending=False).iloc[0]
            _render_takeaway_card(
                "Executive Takeaway — Prediktor Utama Pembelian",
                (
                    f"Model mencapai <b>ROC-AUC {float(summary['roc_auc']):.4f}</b> dengan fitur paling "
                    f"berpengaruh <code>{html.escape(str(top_feat['feature_name']))}</code> "
                    f"(bobot <b>{float(top_feat['importance_score']):.4f}</b>)."
                ),
                variant="success",
            )

        _render_modern_table(
            ml_df,
            key_prefix="tbl_ml",
            title="Detail Evaluasi & Bobot Fitur ML",
            global_search=global_search,
            default_page_size=8,
        )


def _match_spec_from_filename(filename: str) -> str | None:
    """Resolve target PostgreSQL table name from canonical or Colab CSV filenames."""
    lowered = Path(filename).name.lower()
    for spec in TABLE_SPECS:
        if lowered in spec.csv_filenames:
            return spec.table_name
    return None


def _render_csv_sync_page(
    tables: dict[str, pd.DataFrame],
    status: ConnectionStatus,
) -> None:
    """Render Screen 5: Serving Layer Health Summary, CSV Upload Validation, and DB Sync."""
    with st.container(border=True):
        st.markdown("#### Status 6 Tabel Serving Layer Saat Ini")
        st.caption(f"Sumber aktif: **{status.source_mode}** — {status.detail}")
        health_rows = []
        for spec in TABLE_SPECS:
            df_t = tables.get(spec.table_name, pd.DataFrame())
            health_rows.append(
                {
                    "nama_tabel": spec.table_name,
                    "jumlah_baris": len(df_t),
                    "jumlah_kolom": len(df_t.columns),
                    "status": "Success" if not df_t.empty else "Empty",
                    "sumber_data": status.source_mode,
                }
            )
        health_df = pd.DataFrame(health_rows)
        rows_html = "".join(
            f"<tr><td><code>{html.escape(r.nama_tabel)}</code></td>"
            f"<td>{r.jumlah_baris:,}</td>"
            f"<td>{r.jumlah_kolom}</td>"
            f"<td>{_format_cell_badge('status', r.status)}</td>"
            f"<td>{html.escape(r.sumber_data)}</td></tr>"
            for r in health_df.itertuples(index=False)
        )
        st.markdown(
            f"""
            <div class="modern-table-wrap" role="region" aria-label="Status Tabel Serving Layer">
                <table class="modern-table">
                    <thead><tr><th>Nama Tabel</th><th>Baris Aktif</th><th>Kolom</th><th>Status</th><th>Sumber Data</th></tr></thead>
                    <tbody>{rows_html}</tbody>
                </table>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with st.container(border=True):
        st.markdown("#### Unggah CSV Hasil PySpark Colab & Sinkronisasi ke PostgreSQL")
        st.caption(
            "Mendukung nama berkas kanonik (`funnel_summary.csv`) maupun ekspor Colab "
            "(`tabel_conversion_funnel_dropoff.csv`, `tabel_benchmark_pyspark_vs_pandas.csv`, dll.)."
        )

        uploaded_files = st.file_uploader(
            "Pilih satu atau lebih berkas CSV:",
            type=["csv"],
            accept_multiple_files=True,
        )

        validated_records: dict[str, list[dict[str, Any]]] = {}
        preview_frames: dict[str, pd.DataFrame] = {}
        table_options = [spec.table_name for spec in TABLE_SPECS]

        if uploaded_files:
            for uploaded in uploaded_files:
                guessed = _match_spec_from_filename(uploaded.name)
                default_idx = table_options.index(guessed) if guessed else 0
                target_table = st.selectbox(
                    f"Target tabel untuk `{uploaded.name}`:",
                    options=table_options,
                    index=default_idx,
                    key=f"map_{uploaded.name}",
                )
                try:
                    raw_df = pd.read_csv(uploaded)
                    records = validate_and_prepare_records(
                        raw_df, TABLE_SPEC_BY_NAME[target_table]
                    )
                    validated_records[target_table] = records
                    preview_frames[target_table] = pd.DataFrame(records)
                    st.success(
                        f"`{uploaded.name}` → `{target_table}` lolos validasi skema ({len(records)} baris)."
                    )
                except Exception as exc:
                    st.error(f"Validasi `{uploaded.name}` gagal: {exc}")

            col_prev, col_push = st.columns(2)
            with col_prev:
                if st.button(
                    "👁️ Terapkan CSV ke Preview Dashboard",
                    disabled=len(preview_frames) == 0,
                    use_container_width=True,
                ):
                    base_tables, _ = load_all_serving_tables(force_fallback=True)
                    base_tables.update(preview_frames)
                    st.session_state["uploaded_tables_override"] = base_tables
                    st.toast("Data CSV diterapkan ke preview dashboard.", icon="👁️")
                    st.rerun()

            with col_push:
                if st.button(
                    "🚀 Push Semua 6 Tabel ke PostgreSQL (Atomik)",
                    disabled=len(validated_records) != len(TABLE_SPECS),
                    use_container_width=True,
                ):
                    db_url = resolve_database_url()
                    if not db_url:
                        st.toast("DATABASE_URL belum dikonfigurasi.", icon="⚠️")
                        st.error("DATABASE_URL belum dikonfigurasi pada .env atau st.secrets.")
                    else:
                        engine = get_db_engine(db_url)
                        push_datasets_to_db(validated_records, engine)
                        clear_query_cache()
                        st.toast("Seluruh 6 tabel berhasil disinkronkan ke PostgreSQL!", icon="✅")
                        st.success("Sinkronisasi atomik ke PostgreSQL berhasil.")
        else:
            st.info(
                "Belum ada berkas CSV diunggah. Anda juga dapat mengisi database dengan dataset seed deterministik."
            )

        st.divider()
        st.markdown("#### Quick Seed Fallback ke PostgreSQL")
        if st.button("🌱 Seed Dataset Deterministik ke PostgreSQL", key="btn_seed_db"):
            db_url = resolve_database_url()
            if not db_url:
                st.toast("DATABASE_URL belum dikonfigurasi.", icon="⚠️")
                st.warning(
                    "DATABASE_URL belum disetel dengan kredensial aktif (.env / st.secrets). "
                    "Jalankan `push_to_db.py --init-schema --seed-fallback` setelah kredensial siap."
                )
            else:
                payload = {
                    spec.table_name: validate_and_prepare_records(
                        FALLBACK_GENERATORS[spec.table_name](), spec
                    )
                    for spec in TABLE_SPECS
                }
                engine = get_db_engine(db_url)
                push_datasets_to_db(payload, engine)
                clear_query_cache()
                st.toast("Seed deterministik berhasil dimuat ke PostgreSQL!", icon="✅")
                st.success("Seed deterministik berhasil dimuat ke seluruh 6 tabel PostgreSQL.")


def main() -> None:
    """Entrypoint utama dashboard BI Clickstream Big Data Analytics."""
    theme_mode = _resolve_active_theme()
    _inject_theme_css(theme_mode)

    force_fallback = bool(st.session_state.get("force_fallback_toggle", False))
    override_tables = st.session_state.get("uploaded_tables_override")

    if isinstance(override_tables, dict):
        tables = override_tables
        status = ConnectionStatus(
            is_connected=False,
            source_mode="Preview Mode: Uploaded CSV",
            detail="Menampilkan data CSV tervalidasi pada sesi lokal.",
        )
        is_csv_override = True
    else:
        with st.spinner("Memuat data ringkasan Serving Layer..."):
            tables, status = load_all_serving_tables(force_fallback=force_fallback)
        is_csv_override = False

    available_scenarios = tables["benchmark_metrics"]["skenario"].tolist()
    active_page, selected_scenarios = _render_sidebar_and_mobile_nav(
        status, available_scenarios, theme_mode
    )
    global_search = _render_top_bar(
        active_page, theme_mode, status, is_csv_override, tables
    )
    _render_main_nav_bar(active_page)
    _render_kpi_strip(tables, theme_mode)

    bench_filtered = tables["benchmark_metrics"][
        tables["benchmark_metrics"]["skenario"].isin(selected_scenarios)
    ]
    sampling_filtered = tables["sampling_validation"][
        tables["sampling_validation"]["skenario"].isin(selected_scenarios)
    ]

    if active_page == "funnel":
        _render_funnel_page(
            tables["funnel_summary"],
            theme_mode,
            global_search,
            hourly_df=tables["hourly_conversion"],
            bench_df=bench_filtered,
        )
    elif active_page == "temporal":
        _render_temporal_page(
            tables["hourly_conversion"],
            tables["daily_conversion"],
            theme_mode,
            global_search,
        )
    elif active_page == "benchmark":
        _render_benchmark_page(bench_filtered, theme_mode, global_search)
    elif active_page == "sampling_ml":
        _render_sampling_ml_page(
            sampling_filtered, tables["ml_evaluation"], theme_mode, global_search
        )
    elif active_page == "csv_sync":
        _render_csv_sync_page(tables, status)


if __name__ == "__main__":
    main()
