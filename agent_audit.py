#!/usr/bin/env python3
# MIT License
#
# Copyright (c) 2026 Mirko Brombin
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

"""
Go Open Weights · Analyze coding agent logs and open the JSON report in the browser.
"""

import argparse
import hashlib
import multiprocessing
import threading
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, wait, FIRST_COMPLETED
import curses
import json
import math
import os
import re
import shutil
import sqlite3
import statistics
import sys
import tempfile
import time
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple


# =============================================================================
# REFERENCE RATES (December 2026 — USD per 1M tokens)
# =============================================================================

# Public model-owner API list prices, not harness-reported costs.
# USD per million: input, cache read, cache write, output.
FRONTIER_RATES = {
    "gpt-6.3-astra": (8, .4, 10, 40),
    "gpt-6.2-astra": (8, .4, 10, 40),
    "gpt-6.2-sol": (2, .1, 2.5, 10),
    "gpt-6.2-terra": (1, .05, 1.25, 5),
    "gpt-6.1-sol": (2, .1, 2.5, 10),
    "gpt-6.1-terra": (1, .05, 1.25, 5),
    "gpt-5.6-terra": (2, .2, 2.5, 12),
    "gpt-6-luna": (.1, .01, .125, .5),
    "opus-5-5": (4, .2, 5, 20),
    "opus-5": (5, .5, 6.25, 25),
    "haiku-5-5": (.1, .01, .125, .5),
    "glm-5.4": (1.4, .26, 1.4, 4.4),
    "sonnet-5-5": (2, .1, 2.5, 10),
    "fable-5-2": (8, .2, 10, 40),
    "deepseek-v4-1-flash": (.30, .006, .30, 1.20),
    "deepseek-v4-pro": (1.32, .044, 1.32, 3.96),
}

def model_reference(model):
    key = model.lower().rsplit("/", 1)[-1].removeprefix("claude-").replace("opus-5.5", "opus-5-5").replace("sonnet-5.5", "sonnet-5-5").replace("haiku-5.5", "haiku-5-5").replace("fable-5.2", "fable-5-2").replace("v4.1", "v4-1")
    for needle, rates in sorted(FRONTIER_RATES.items(), key=lambda item: -len(item[0])):
        # Never silently price an unknown model version as an older model.
        if key == needle or re.fullmatch(re.escape(needle) + r"(?::[a-z0-9._-]+|-20[0-9-]+|-latest)", key):
            provider = "OpenAI" if needle.startswith("gpt") else "DeepSeek" if needle.startswith("deepseek") else "Ollama Cloud" if needle.startswith("glm") else "Anthropic"
            url = {"OpenAI": "https://developers.openai.com/api/docs/models/"+needle, "Anthropic": "https://platform.claude.com/docs/en/models/"+needle+"/overview", "DeepSeek": "https://api-docs.deepseek.com/quick_start/pricing", "Ollama Cloud": "https://ollama.com/pricing"}[provider]
            note = "Standard API rates; cache write assumes 30 min; long-context requests above 272k priced separately." if provider == "OpenAI" else "Standard API rates; cache write assumes 5 min." if provider == "Anthropic" else "Published Ollama hosting rates used as a reference; model-owner API pricing unavailable. Cache writes treated as uncached input." if provider == "Ollama Cloud" else "Peak list price baseline, not the actual provider bill."
            if needle == "haiku-5-5":
                note += " Requests above 100k input tokens cost 5× the base rates."
            return {"model": needle, "provider": provider, "url": url, "rates": rates, "note": note}
    return None

# Public, reproducible author measurements (no account/session identifiers).
# Pi calibration uses token-weighted cache reuse and mean output per call.
# Keep the separate wall-clock trial for the explicit elapsed-time example only.
MIGRATION_REFERENCE = {
    "author": "Mirko Brombin",
    "date": "2026-12-20",
    "pi_deepseek": {"harness":"Pi (native)", "provider":"Ollama Cloud", "model":"DeepSeek V4.1 Flash 1214",
                    "source":"builtin-pi-1214-4283","minutes":375.6108166666666,"time_basis":"active",
                    "requests":4283,"fresh_input":9190943,"cached_input":954734976,
                    "cache_write":0,"output":2398437},
    "pi_elapsed": {"harness":"Pi (native)", "provider":"Ollama Cloud", "model":"DeepSeek V4.1 Flash 1214",
                    "minutes":90,"windows":3,"requests":119,"fresh_input":355127,"cached_input":18177024,
                    "cache_write":0,"output":80028},
    "bito_1214":"https://bito.ai/blog/deepseek-v4-1-flash-1214-vs-1017/",
    "fireworks_run":"https://fireworks.ai/blog/deepseek-v4-1-flash-vs-astra-benchmarks",
    "native_pi": {"harness": "Pi (native)", "model": "GPT-6.3 Astra", "minutes": 5,
                  "requests": 23, "cached_input": 4529992, "fresh_input": 18555, "cache_write": 0, "output": 7515},
    "target_sample": {"harness": "Claude Code (native)", "model": "DeepSeek V4.1 Flash 1214", "minutes": 5,
                      "requests": 14, "cached_input": 6869248, "fresh_input": 1144516, "cache_write": 0, "output": 5430},
    "cache_share": 4529992 / (4529992 + 18555),
    "request_pace_factor": 1.0,
    "independent_cache_share": .966,
    "independent_source": "https://www.requesty.ai/blog/deepseek-v4-1-flash-1214-coding-benchmark",
    "cost_benchmark_source": "https://bito.ai/blog/deepseek-v4-1-flash-1214-benchmark-vs-claude-opus-sonnet-haiku/",
    "model_card": "https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash-1214",
}

TARGET_MODEL_INFO = {
    "id": "deepseek-v4.1-flash-1214",
    "name": "DeepSeek V4.1 Flash 1214",
    "release_date": "2026-12-14",
    "params_total_b": 763,
    "context_window": 1_000_000,
    "q4_km_gb": 571.6,
    "magnitude_min_vram_gb": 24,
    "magnitude_min_ram_gb": 64,
    "magnitude_min_nvme_gb": 250,
    "magnitude_3090_tps": 12.0,
    "note": (
        "Open-weight migration candidate compared with Claude Opus 5.5 and recent GPT models "
        "for agentic coding and computer use (benchmark claims not independently verified)."
    ),
}

# Four selected cloud providers for DeepSeek V4.1 Flash 1214
CLOUD_PROVIDERS_CATALOG = [
    {
        "id": "ollama_cloud",
        "name": "Ollama Cloud",
        "billing_model": "Included credits (3× on Pro/Max) + pay-as-you-go",
        "zdr": "0 days (US/EU)",
        "url": "https://ollama.com/pricing",
        "peak_in": 0.30,
        "peak_cache": 0.006,
        "peak_out": 1.20,
        "offpeak_in": 0.15,
        "offpeak_cache": 0.003,
        "offpeak_out": 0.60,
        "offpeak_note": "Off-peak outside 12:00–18:00 UTC Mon–Fri and throughout the weekend",
        "plans": [
            {"id": "ollama_payg", "label": "Ollama Cloud — Pay-as-you-go", "monthly_fee": 0.0, "included_credits": 0.0, "notes": "No subscription fee; pay per use"},
            {"id": "ollama_pro", "label": "Ollama Cloud — Pro ($20/m → $60 credits)", "monthly_fee": 20.0, "included_credits": 60.0, "notes": "3× credit multiplier up to $60/month"},
            {"id": "ollama_max", "label": "Ollama Cloud — Max ($100/m → $300 credits)", "monthly_fee": 100.0, "included_credits": 300.0, "notes": "3× credit multiplier up to $300/month, 10 concurrent requests"},
            {"id": "ollama_team", "label": "Ollama Cloud — Team ($500/m → $1,000 credits)", "monthly_fee": 500.0, "included_credits": 1000.0, "notes": "Shared pool, unlimited users"},
        ],
    },
    {
        "id": "fireworks",
        "name": "Fireworks AI",
        "billing_model": "Serverless pay-per-token (Standard / Flex / Spot)",
        "zdr": "Zero data retention / optional sovereign deployment",
        "url": "https://fireworks.ai/pricing",
        "tiers": [
            {"id": "fw_standard", "label": "Fireworks — Standard (1214)", "in": 0.15, "cache": 0.003, "out": 0.60, "notes": "Session affinity, up to 99.6% cache hit, low latency"},
            {"id": "fw_flex", "label": "Fireworks — Flex (1214)", "in": 0.075, "cache": 0.0, "out": 0.60, "notes": "Free cache reads ($0.00); designed for background workloads"},
            {"id": "fw_spot", "label": "Fireworks — Spot (1214)", "in": 0.075, "cache": 0.0015, "out": 0.30, "notes": "Spare capacity, retries may be required"},
            {"id": "fw_flex_spot", "label": "Fireworks — Flex Spot (1214)", "in": 0.0375, "cache": 0.0, "out": 0.30, "notes": "Tier 3+ and Enterprise only, spare capacity"},
        ],
    },
    {
        "id": "openrouter",
        "name": "OpenRouter",
        "billing_model": "Pay-per-token aggregator (+5.5% credit top-up fee)",
        "zdr": "Depends on the routed provider (optional ZDR filter)",
        "url": "https://openrouter.ai/deepseek/deepseek-v4.1-flash-1214",
        "fee_mult": 1.055,
        "tiers": [
            {"id": "or_smart", "label": "OpenRouter — Illustrative lower-price route", "in": 0.12, "cache": 0.0024, "out": 0.48, "notes": "Illustrative route quote; actual endpoint rates and availability vary."},
            {"id": "or_std", "label": "OpenRouter — Standard routing / high reliability", "in": 0.15, "cache": 0.003, "out": 0.60, "notes": "Primary ZDR endpoints (Fireworks/Baseten/Together) +5.5% fee"},
        ],
    },
    {
        "id": "opencode",
        "name": "OpenCode (Go & Console)",
        "billing_model": "Go subscription (5h/weekly caps) or Console pay-as-you-go",
        "zdr": "0 days (Go and Console on DeepSeek V4.1 Flash 1214)",
        "url": "https://opencode.ai/docs/console/go/",
        "go_peak_in": 0.30,
        "go_peak_cache": 0.006,
        "go_peak_out": 1.20,
        "go_offpeak_in": 0.15,
        "go_offpeak_cache": 0.003,
        "go_offpeak_out": 0.60,
        "plans": [
            {"id": "oc_go", "label": "OpenCode Go ($10/m → $100 allowance)", "monthly_fee": 10.0, "allowance": 100.0, "cap_5h_pct": 0.20, "cap_week_pct": 0.50, "notes": "Reported compatible with Pi, Claude Code and Codex. Caps: $20/5h, $50/week."},
            {"id": "oc_go_plus", "label": "OpenCode Go Plus ($40/m → $200 allowance)", "monthly_fee": 40.0, "allowance": 200.0, "cap_5h_pct": 0.20, "cap_week_pct": 0.50, "notes": "Caps: $40/5h, $100/week. Optional extra usage through Console."},
        ],
        "console": {
            "id": "oc_console",
            "label": "OpenCode Console / formerly Zen (-60% promotion)",
            "in": 0.12,
            "cache": 0.0024,
            "out": 0.48,
            "fee_mult": 1.046,
            "notes": "Prepaid (+4.6% + $0.31 top-up fee), no 5h/weekly cap",
        },
    },
]

LOCAL_PROFILES = [
    {
        "id": "local_magnitude_3090",
        "name": "Local Budget — 1× RTX 3090 (24 GB) + 64 GB RAM + NVMe (Magnitude)",
        "hw_cost_usd": 1700.0,
        "amort_months": 36,
        "monthly_power_usd": 22.0,
        "tok_per_sec": 12.0,
        "max_comfortable_ctx": 128_000,
        "concurrency": 1,
        "pros": "Local inference, low fixed cost; a used 24 GB GPU with Magnitude expert offloading (Apache 2.0).",
        "cons": "~12 tok/s: slow for tight agent loops or parallel agents; requires ~250 GB of fast NVMe storage.",
    },
    {
        "id": "local_workstation",
        "name": "Local Workstation — Mac Studio Ultra / 2× RTX 4090–5090 + 192–512 GB RAM",
        "hw_cost_usd": 6500.0,
        "amort_months": 36,
        "monthly_power_usd": 38.0,
        "tok_per_sec": 32.0,
        "max_comfortable_ctx": 256_000,
        "concurrency": 2,
        "pros": "Responsive single-agent inference, local data, no provider rate limits.",
        "cons": "High upfront cost; full DeepSeek V4.1 Flash Q4_K_M (571.6 GB) still requires offloading or ~600+ GB of memory.",
    },
    {
        "id": "local_cluster",
        "name": "Local Full-Weights — Server 768 GB–1 TB RAM / Multi-GPU (full Q4_K_M)",
        "hw_cost_usd": 18000.0,
        "amort_months": 36,
        "monthly_power_usd": 110.0,
        "tok_per_sec": 75.0,
        "max_comfortable_ctx": 1_000_000,
        "concurrency": 6,
        "pros": "Estimated cloud-like speed, 1M context, concurrent agents, local control.",
        "cons": "High fixed cost; evaluate against sustained cloud usage above ~$600/month.",
    },
]


# =============================================================================
# CORE UTILITIES
# =============================================================================

def parse_ts(v: Any) -> Optional[datetime]:
    if v is None:
        return None
    if isinstance(v, (int, float)):
        if v <= 0:
            return None
        ts = v / 1000.0 if v > 1e12 else float(v)
        try:
            return datetime.fromtimestamp(ts, tz=timezone.utc)
        except (OSError, OverflowError, ValueError):
            return None
    s = str(v).strip()
    if not s:
        return None
    try:
        if s.isdigit():
            return parse_ts(int(s))
        t = datetime.fromisoformat(s.replace("Z", "+00:00"))
        return t.astimezone(timezone.utc) if t.tzinfo else t.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def num(d: dict, *ks: str) -> int:
    for k in ks:
        v = d.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
            return int(v)
    return 0


def fnum(d: dict, *ks: str) -> float:
    for k in ks:
        v = d.get(k)
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v >= 0:
            return float(v)
    return 0.0


def match_model(model_key: str, model_filter: str) -> bool:
    if not model_filter:
        return True
    return model_filter in (model_key or "").lower()


def pct(vals: List[float], q: float) -> Optional[float]:
    if not vals:
        return None
    s = sorted(vals)
    idx = (len(s) - 1) * q
    lo, hi = math.floor(idx), math.ceil(idx)
    if lo == hi:
        return round(s[lo], 2)
    return round(s[lo] + (s[hi] - s[lo]) * (idx - lo), 2)


def stats_summary(vals: List[float]) -> Optional[Dict[str, float]]:
    if not vals:
        return None
    return {
        "min": round(min(vals), 2),
        "median": round(statistics.median(vals), 2),
        "mean": round(sum(vals) / len(vals), 2),
        "p95": pct(vals, 0.95),
        "max": round(max(vals), 2),
    }


# Each harness has its own queue. A file stays on one worker so session
# state, cumulative token deltas and streamed-message deduplication stay local.
_worker_bytes = None
_worker_index = None
_display_lock = threading.Lock()
# Terminal display. Only the coordinator writes frames. Workers publish numbers,
# never paths, prompts, credentials or arbitrary terminal escape sequences.
ASCII = any("utf" not in (stream.encoding or "").lower() for stream in (sys.stdout,sys.stderr))
def glyph(symbol, fallback):
    return fallback if ASCII else symbol

ACCENT = {
    "claude": ("✳","*","Claude", (245,147,101),209),
    "codex": ("❉","@","OpenAI", (86,224,184),79),
    "agy": ("✦","+","Gemini", (118,170,255),111),
    "deepseek": ("◒","D","DeepSeek", (97,145,255),69),
    "pi": ("π","P","Pi", (200,153,255),177),
    "pi-claude": ("π✳","P*","Pi + Bridge", (255,181,125),215),
    "opencode": ("▣","O","OpenCode", (211,220,236),252),
    "cursor": ("◇","C","Cursor", (198,213,225),251),
    "glm": ("◈","G","GLM", (89,210,239),81),
    "qwen": ("✧","Q","Qwen", (179,138,255),141),
    "muted": ("·",".","", (140,158,181),109),
    "line": ("─","-","", (69,85,110),60),
    "text": ("•","o","", (231,238,248),255),
    "amber": ("!","!","", (250,197,92),221),
}
FAMILIES = tuple(ACCENT)
def icon(key):
    return glyph(*ACCENT[key][:2])

def model_family(model):
    name=model.lower().rsplit("/",1)[-1]
    for needle,key in (("deepseek","deepseek"),("claude","claude"),("opus","claude"),
                       ("sonnet","claude"),("haiku","claude"),("gemini","agy"),
                       ("gpt","codex"),("codex","codex"),("glm","glm"),("qwen","qwen")):
        if needle in name:
            return key
    return None

def terminal(stream):
    return stream.isatty() and os.environ.get("TERM")!="dumb"

def color(key, text, bold=False, stream=None):
    if not terminal(stream or sys.stderr) or "NO_COLOR" in os.environ:
        return text
    _,_,_,rgb,index=ACCENT[key]
    code="38;2;"+";".join(map(str,rgb)) if os.environ.get("COLORTERM","").lower() in ("truecolor","24bit") else f"38;5;{index}"
    return "\033["+("1;" if bold else "")+code+"m"+text+"\033[0m"

def safe_label(value):
    return "".join(ch for ch in str(value) if ch.isprintable())

def fit(text,width):
    import unicodedata
    out=[]
    used=0
    for bit in re.split(r"(\x1b\[[0-9;]*m)",text):
        if bit.startswith("\x1b"):
            out.append(bit)
            continue
        for ch in bit:
            n=2 if unicodedata.east_asian_width(ch) in ("W","F") else 1
            if used+n>width:
                return "".join(out)+("\033[0m" if "\033" in text else ""),width
            used+=n
            out.append(ch)
    return "".join(out),used

def units(n):
    for suffix in ("B","K","M","G","T"):
        if n<1024 or suffix=="T":
            return (f"{n:.1f}" if 1<=n<100 and suffix!="B" else f"{n:.0f}")+suffix
        n/=1024

def meter(ratio,width,key):
    ratio=max(0,min(1,ratio))
    count=int(width*ratio)
    return color(key,glyph("━","#")*count)+color("line",glyph("─",".")*(width-count))

def brand(key,name):
    return color(key,icon(key)+" "+name,True)

def worker_model(model):
    if _worker_bytes is None or model==getattr(worker_model,"last",None):
        return
    worker_model.last=model
    key=model_family(model)
    _models[_worker_index]=FAMILIES.index(key)+1 if key else 0

class ScanView:
    def __init__(self,agents):
        self.started=time.monotonic()
        self.groups={a["name"]:dict(key=a["id"],phase="Waiting",rows=[],total=0,n=0,unit="MiB") for a in agents}
        self.lock=threading.Lock()
        self.last_frame=[]
        self.size=None

    def set(self,label,**data):
        with self.lock:
            if label in self.groups:
                self.groups[label].update(data)

    def panel(self,label,g,w,compact=False):
        key=g["key"]
        total=g["total"]
        n=g["n"]
        phase=g["phase"]
        ratio=n/max(total,1)
        ended=phase in ("Ready","Partial")
        p=100 if ended and phase=="Ready" else min(99,int(100*ratio))
        suffix=(f"{p:3}% " if total else "")+phase
        if w>=51 and total:
            suffix+=("  "+units(n)+"/"+units(total) if g["unit"]=="MiB" else f"  {n}/{total} rows")
        head=brand(key,label if w>=52 else {"pi-claude":"Pi Bridge","agy":"Agy"}.get(key,ACCENT[key][2]))
        room=w-fit(head,w)[1]-len(suffix)-2
        lines=[head+" "+(meter(1 if ended else ratio,room,key) if room>=5 else " "*max(0,room))+" "+color("amber" if phase=="Partial" else key,suffix)]
        if ended or compact:
            return lines
        rows=g["rows"]
        if not rows and total and phase.startswith("Reading"):
            rows=[(0,None,n,total,None,False)]
        for slot,file_id,read,size,family,idle in rows:
            k=family or key
            lead=f"  {slot+1:02} "
            if file_id is not None:
                lead+=f"#{file_id+1:03} "
            pct=min(100,int(100*read/max(size,1)))
            tag=(icon(k)+" "+ACCENT[k][2]) if family else ("idle" if idle else "reading")
            if idle:
                tag=("done" if read>=size else "partial") if size else "starting"
            tail=f" {pct:3}%"
            if w>=48:
                tail+=("  "+(units(read)+"/"+units(size)).rjust(13) if g["unit"]=="MiB" else f" {read:6} rows")
            if w>=36:
                tail+="  "+tag.ljust(11)
            width=max(3,w-len(lead)-len(tail))
            lines.append(color("muted",lead)+meter(read/max(size,1),width,k)+color(k if not idle else "muted",tail))
        return lines

    def frame(self,w,h):
        with self.lock:
            groups=[(label,g.copy()) for label,g in self.groups.items()]
        elapsed=time.monotonic()-self.started
        seconds=int(elapsed)
        ready=sum(g["phase"] in ("Ready","Partial") for _,g in groups)
        done=sum(g["n"] for _,g in groups if g["unit"]=="MiB")
        running=sum(not row[-1] for _,g in groups for row in g["rows"] if g["phase"].startswith("Reading"))
        width=max(12,w-2)
        title=color("codex",glyph("▰▰","//")+" GO OPEN WEIGHTS",True) + (color("muted","   /   LIVE SCAN") if width>54 else "")
        meta=f"{seconds//60:02}:{seconds%60:02}   {ready}/{len(groups)} ready"
        if width>72:
            meta=f"{running} readers   {units(done/max(.01,elapsed))}/s   "+meta
        if width<36:meta=f"{ready}/{len(groups)}"
        out=[title+" "*max(1,width-fit(title,width)[1]-len(meta))+color("text",meta,True),color("line",glyph("─","-")*width)]
        columns=2 if width>=118 and len(groups)>1 else 1
        cw=(width-4)//2 if columns==2 else width
        blocks=[self.panel(label,g,cw) for label,g in groups]
        blocks.sort(key=lambda block:-len(block))
        cols=[[] for _ in range(columns)]
        for block in blocks:
            col=min(cols,key=len)
            if col:col.append("")
            col.extend(block)
        lines=[]
        for i in range(max(map(len,cols))):
            parts=[]
            for col in cols:
                line,used=fit(col[i] if i<len(col) else "",cw)
                parts.append(line+" "*(cw-used))
            lines.append(("  "+color("line",glyph("│","|"))+" ").join(parts))
        available=max(1,h-5)
        pages=max(1,math.ceil(len(lines)/available))
        page=(seconds//4)%pages
        out+=lines[page*available:(page+1)*available]
        out+=[color("line",glyph("─","-")*width),color("muted",("Page %d/%d   "%(page+1,pages) if pages>1 else "")+"01 worker   # file   % file progress   "+glyph("·","/")+"   Ctrl+C stop")]
        return [" "+fit(row,width)[0] for row in out[:max(1,h-1)]]

    def paint(self):
        try:
            w,h=os.get_terminal_size(sys.stderr.fileno())
        except OSError:
            w,h=90,24
        w,h=w or 90,h or 24
        lines=self.frame(w,h)
        buf=[]
        if self.size!=(w,h):
            self.size=(w,h)
            self.last_frame=[]
            buf.append("\033[2J")
        for i in range(max(len(lines),len(self.last_frame))):
            line=lines[i] if i<len(lines) else ""
            if i>=len(self.last_frame) or line!=self.last_frame[i]:
                buf.append(f"\033[{i+1};1H\033[2K"+line)
        self.last_frame=lines
        if buf:
            sys.stderr.write("".join(buf))
            sys.stderr.flush()

    def __enter__(self):
        global _live
        if terminal(sys.stderr):
            _live=self
            sys.stderr.write("\033[?1049h\033[?25l")
            sys.stderr.flush()
        return self

    def __exit__(self,*args):
        global _live
        if _live is self:
            _live=None
            sys.stderr.write("\033[0m\033[?25h\033[?1049l")
            sys.stderr.flush()

_live=None



def worker_init(counters,slots,models,next_slot):
    global _worker_bytes,_slots,_models,_slot
    _worker_bytes,_slots,_models=counters,slots,models
    with next_slot.get_lock():
        _slot=next_slot.value
        next_slot.value+=1


def parse_one(aid, roots, cfg, index, path):
    global _worker_index
    _worker_index = index
    _slots[_slot]=index+1
    worker_model.last=None
    cfg.update(single_file=path, jobs=1, read_errors=0)
    cfg.pop("schedule_cache", None)
    cfg["repeats"]=0
    part = ANALYZERS[aid](roots, cfg)
    part["errors"] = cfg["read_errors"]
    part["repeats"]=cfg.get("repeats",0)
    _slots[_slot]=-(index+1)
    return index, part


def batch_scan(aid, roots, files, cfg, started):
    ctx = multiprocessing.get_context("spawn")
    jobs = min(cfg["jobs"],len(files))
    counters = ctx.RawArray("Q",len(files))
    sizes = []
    limit = int(cfg["tail_mb"]*1048576)
    for path in files:
        try:
            size = path.stat().st_size
            sizes.append(min(limit,size) if limit else size)
        except OSError:
            sizes.append(0)
    order = iter(sorted(range(len(files)),key=sizes.__getitem__, reverse=True))
    pieces = [None]*len(files)
    slots=ctx.RawArray("i",jobs)
    models=ctx.RawArray("i",len(files))
    next_slot=ctx.Value("i",0)
    progress=Progress(cfg["label"],sum(sizes))
    def refresh():
        n=sum(counters)
        progress.update(n)
        if _live:
            rows=[]
            for slot,v in enumerate(slots):
                if not v:
                    rows.append((slot,None,0,0,None,True))
                    continue
                i=abs(v)-1
                family=models[i]
                rows.append((slot,i,counters[i],sizes[i],FAMILIES[family-1] if family else None,v<0))
            _live.set(cfg["label"],n=n,rows=rows,phase=f"Reading {completed}/{len(files)}")

    timed_out = False
    completed = 0
    refresh()
    with ProcessPoolExecutor(max_workers=jobs,mp_context=ctx,initializer=worker_init,
                             initargs=(counters,slots,models,next_slot)) as pool:
        pending = set()
        while True:
            while len(pending)<jobs:
                i=next(order,None)
                if i is None:
                    break
                pending.add(pool.submit(parse_one,aid,roots,cfg,i,files[i]))
            if not pending:
                break
            done,pending=wait(pending,timeout=.075,return_when=FIRST_COMPLETED)
            for future in done:
                i,part=future.result()
                pieces[i]=part
                completed+=1
            refresh()
    progress.update(sum(counters),True)
    reqs=[]
    bridge=missing=nbytes=compactions=0
    last=None
    tools,categories,stops=Counter(),Counter(),Counter()
    for part in pieces:
        reqs.extend(part["events"])
        part["events"].clear()
        cfg["read_errors"]+=part["errors"]
        cfg["repeats"]=cfg.get("repeats",0)+part["repeats"]
        bridge+=part["scan"].get("bridge_rows_excluded",0)
        missing+=part.get("usage_coverage",{}).get("unmeasured_events",0)
        nbytes+=part["size"]
        if part["last"] is not None:
            last=max(last or part["last"],part["last"])
        tools.update(part["tools"])
        categories.update(part["categories"])
        stops.update(part["stops"])
        compactions+=part["compactions"]
    reqs.sort(key=lambda r:r["t"])
    end=cfg["now"] if cfg["anchor"]=="now" else last
    result=build_report(aid,cfg["label"],pieces[0]["root"],completed,nbytes,timed_out,
                        time.monotonic()-started,last,None,end,reqs,tools,categories,
                        stops,compactions,cfg)
    if aid=="claude":
        result["scan"]["bridge_rows_excluded"]=bridge
    if aid in ("agy","cursor"):
        set_usage_coverage(result,missing)
    return result


def can_batch(cfg,files):
    return cfg.get("jobs",1)>1 and len(files)>1 and cfg["all"] and math.isinf(cfg["timeout"])


def run_scan(agent,cfg):
    aid=agent["id"]
    local=dict(cfg,label=agent["name"],read_errors=0,schedule_cache={})
    if _live:_live.set(agent["name"],phase="Indexing")
    parent=ANALYZERS[aid](agent["roots"],local)
    for record in parent.get("_sampled_reports") or [parent]:
        record["scan"]["read_errors"]=local["read_errors"]
        record["scan"]["codex_repeated_counts"]=local.get("repeats",0)
    if _live:_live.set(agent["name"],phase="Schedule",rows=[])
    estimate=read_schedule(aid,agent["roots"],local,local["schedule_cache"])
    if _live:_live.set(agent["name"],phase="Partial" if local["read_errors"] or parent["scan"].get("timed_out") else "Ready",rows=[])
    return parent,estimate


class Progress:
    def __init__(self, label, total, unit="MiB"):
        self.label, self.total, self.unit = label, total, unit
        self.last = -1
        self.next = 0
        self.update(0)

    def update(self, n, done=False):
        if _worker_bytes is not None:
            _worker_bytes[_worker_index]=n
            return
        if _live:
            if done:
                _live.set(self.label,n=n,total=self.total,unit=self.unit,phase="Calculating",rows=[])
            else:
                _live.set(self.label,n=n,total=self.total,unit=self.unit,phase="Reading")
            return
        if not done and time.monotonic()<self.next:
            return
        pct = 100 if done else min(99, int(n*100/max(1,self.total)))
        tty = sys.stderr.isatty()
        if not done and self.last >= 0 and not tty and pct//10 <= self.last//10:
            return
        self.next = time.monotonic()+.2
        self.last = pct
        bar = "#"*(pct//5)+"."*(20-pct//5)
        size = f"{n/1048576:.1f}/{self.total/1048576:.1f}" if self.unit=="MiB" else f"{n}/{self.total}"
        line=f"{self.label} [{bar}] {pct:3}% {size} {self.unit}"
        with _display_lock:
            if tty:
                line=brand("pi",self.label)+"  "+meter(pct/100,18,"pi")+color("text",f" {pct:3}%  {size} {self.unit}")
                line=fit(line,max(10,shutil.get_terminal_size((100,25)).columns-1))[0]
                print("\r\033[K"+line,file=sys.stderr,end="\n" if done else "",flush=True)
            else:
                print(line,file=sys.stderr,flush=True)


def scan_inputs(files, limit, label, cfg):
    entries=[]
    def warn():
        cfg["read_errors"]=cfg.get("read_errors",0)+1
        if _live or _worker_bytes is not None:return
        print(f"\n[{label}] Could not read a log. Results may be incomplete.",file=sys.stderr)
    for path in files:
        try:
            size=path.stat().st_size
            entries.append((path,size,min(size,limit) if limit else size))
        except OSError:
            warn()
    if not entries:
        return
    progress=Progress(label,sum(x[2] for x in entries))
    offset=0
    for path,size,n in entries:
        def lines(path=path,size=size,n=n,base=offset):
            try:
                with path.open("rb") as stream:
                    start=size-n
                    if start:
                        stream.seek(start-1)
                        if stream.read(1)!=b"\n":
                            stream.readline()
                    pos=stream.tell()
                    checkpoint=pos
                    while pos<size:
                        line=stream.readline(size-pos)
                        if not line:
                            warn()
                            break
                        pos+=len(line)
                        if pos-checkpoint>=262144:
                            progress.update(base+pos-start)
                            checkpoint=pos
                        yield line
            except OSError:
                warn()
        yield path,lines(),n
        offset+=n
        progress.update(offset)
    progress.update(offset,True)


def list_recent_files(root: Path, limit: int, suffix: str = ".jsonl", predicate: Optional[Callable[[Path], bool]] = None, spread: bool = False) -> List[Path]:
    if not root.exists():
        return []
    entries: List[Tuple[float, Path]] = []
    stack = [root]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for e in it:
                    if e.is_dir(follow_symlinks=False):
                        stack.append(Path(e.path))
                    elif e.name.endswith(suffix) and e.is_file(follow_symlinks=False):
                        try:
                            st = e.stat()
                        except OSError:
                            continue
                        path = Path(e.path)
                        if predicate is None or predicate(path):
                            entries.append((st.st_mtime, path))
        except OSError:
            continue
    entries.sort(key=lambda x: x[0], reverse=True)
    if spread and len(entries) > limit and limit > 1:
        # Keep recent files for model discovery and sample the rest across the full mtime range.
        recent = max(1, limit // 2)
        remaining = limit - recent
        older = entries[recent:]
        indices = [round(i * (len(older)-1) / max(1, remaining-1)) for i in range(remaining)] if remaining > 1 else [len(older)-1]
        return [p for _, p in entries[:recent]] + [older[i][1] for i in indices]
    return [p for _, p in entries[:limit]]


def human_age(mtime: Optional[float]) -> str:
    if not mtime:
        return "unknown"
    delta = max(0.0, time.time() - mtime)
    if delta < 60:
        return f"{int(delta)}s ago"
    if delta < 3600:
        return f"{int(delta // 60)}m ago"
    if delta < 86400:
        return f"{delta / 3600:.1f}h ago"
    return f"{int(delta // 86400)}d ago"


def classify_tool(name: Any, args: Any) -> str:
    n = str(name).lower()
    if n in ("bash", "exec", "shell", "run_command", "command", "terminal"):
        base = "shell"
    elif n in ("read", "read_file", "view_file", "cat"):
        base = "read"
    elif n in ("edit", "write", "write_file", "replace", "apply_patch", "multiedit"):
        base = "edit_write"
    elif n in ("grep", "glob", "find", "rg", "grep_search", "find_by_name", "ls"):
        base = "search"
    elif "codemode" in n:
        base = "codemode"
    elif n in ("task", "agent", "subagent"):
        base = "subagent"
    else:
        base = "other"

    s = json.dumps(args, ensure_ascii=False).lower() if args is not None else ""
    if "telephone_heartbeat" in n or re.search(r"\btelephone\s+heartbeat\b", s):
        return "telephone_heartbeat"
    if "telephone" in n or re.search(r"\btelephone(?:_|\s)", s):
        return "telephone_other"
    if re.search(r"\bomni-notes\b", s) or "omni" in n:
        return "omni"
    if re.search(r"\bwg\s+(?:resume|ready|new|add|claim|note|hook|status|done|show|list|edit)\b", s):
        return "work_graph"
    if "project-native-style" in s:
        return "native_style"
    if "cerberus" in s or "cerberus" in n:
        return "cerberus"
    if "product-design" in s:
        return "product_design"
    if n in ("skill", "skill_tool"):
        return "other_skill"
    return base


def extract_cost(u: dict) -> Optional[Dict[str, float]]:
    c = u.get("cost")
    if isinstance(c, (int, float)) and not isinstance(c, bool):
        return {"total": float(c), "input": 0.0, "output": 0.0, "cache_read": 0.0, "cache_write": 0.0}
    if isinstance(c, dict):
        inp = fnum(c, "input", "inputCost")
        out = fnum(c, "output", "outputCost")
        cr = fnum(c, "cacheRead", "cache_read")
        cw = fnum(c, "cacheWrite", "cache_write")
        tot = fnum(c, "total", "totalCost")
        if tot == 0.0 and (inp + out + cr + cw) > 0:
            tot = inp + out + cr + cw
        return {"total": tot, "input": inp, "output": out, "cache_read": cr, "cache_write": cw}
    return None


def estimate_frontier_cost(model_key: str, fresh: int, cached: int, cache_write: int, output: int) -> Dict[str, float]:
    ref = model_reference(model_key)
    if not ref:
        return None
    r_in, r_cr, r_cw, r_out = ref["rates"]
    if ref["provider"] == "OpenAI" and fresh + cached + cache_write > 272000:
        r_in *= 2
        r_cr *= 2
        r_cw *= 2
        r_out *= 1.5
    if ref["model"] == "haiku-5-5" and fresh + cached + cache_write > 100000:
        r_in, r_cr, r_cw, r_out = (r * 5 for r in (r_in, r_cr, r_cw, r_out))
    ci = (fresh / 1e6) * r_in
    ccr = (cached / 1e6) * r_cr
    ccw = (cache_write / 1e6) * r_cw
    co = (output / 1e6) * r_out
    return {
        "total": ci + ccr + ccw + co,
        "input": ci,
        "cache_read": ccr,
        "cache_write": ccw,
        "output": co,
    }


# =============================================================================
# INSTALLED AGENT DISCOVERY
# =============================================================================

PI_NATIVE = "pi"
PI_CLAUDE_BRIDGE = "pi-claude"
PI_NAMES = {PI_NATIVE: "Pi (native)", PI_CLAUDE_BRIDGE: "Pi + Claude Bridge"}


def pi_harness(model_key: str) -> str:
    return PI_CLAUDE_BRIDGE if model_key.lower().split("/", 1)[0] == "claude-bridge" else PI_NATIVE


def pi_message_model(d: dict, m: dict) -> str:
    model = str(m.get("model") or d.get("model") or "")
    provider = m.get("provider") or d.get("provider")
    return f"{provider}/{model}" if provider and model else (model or str(provider or "unknown"))


def is_pi_assistant(d: dict, m: dict) -> bool:
    return d.get("type") == "assistant" or (d.get("type") == "message" and m.get("role") == "assistant")


def is_bridge_workdir(value: Any) -> bool:
    # The bridge's dedicated cwd appears both as a real path and as the
    # dash-encoded Claude projects directory in the supplied report.
    return any(part == ".pi-agent-claude-bridge-work" or part.endswith("--pi-agent-claude-bridge-work")
               for part in re.split(r"[/\\]", str(value or "")))


def pi_discovery(root: Path, max_files: int, tail_mb: float) -> Dict[str, List[Path]]:
    found = {key: [] for key in PI_NAMES}
    files=list_recent_files(root,max_files,".jsonl",spread=True)
    for path,lines,_ in scan_inputs(files,int(tail_mb*1048576),"Pi discovery",{}):
        kinds = set()
        for raw in lines:
            try:
                d = json.loads(raw)
            except (ValueError, UnicodeError):
                continue
            if not isinstance(d, dict):
                continue
            m = d.get("message") if isinstance(d.get("message"), dict) else {}
            if is_pi_assistant(d, m):
                kinds.add(pi_harness(pi_message_model(d, m)))

        for kind in kinds:
            found[kind].append(path)
    return found


def discover_agents(home: Path, overrides: Dict[str, Optional[Path]], max_files: int = 30, tail_mb: float = 12.0) -> List[Dict[str, Any]]:
    pi_root = overrides.get("pi") or (Path(os.environ.get("PI_AGENT_DIR", str(home / ".pi/agent"))) / "sessions")
    codex_root = overrides.get("codex") or (Path(os.environ.get("CODEX_HOME", str(home / ".codex"))) / "sessions")
    claude_root = overrides.get("claude") or (Path(os.environ.get("CLAUDE_CONFIG_DIR", str(home / ".claude"))) / "projects")
    opencode_root = overrides.get("opencode") or (home / ".local/share/opencode")
    cursor_root = overrides.get("cursor") or (home / ".cursor/projects")

    agy_candidates = [
        overrides.get("agy"),
        home / ".gemini/antigravity-cli/brain",
        home / ".gemini/antigravity/brain",
        home / ".gemini/antigravity-ide/brain",
    ]
    agy_roots = [p for p in agy_candidates if p and p.exists()]

    pi_files = pi_discovery(pi_root, max_files, tail_mb)
    specs = [
        {"id": PI_NATIVE, "name": PI_NAMES[PI_NATIVE], "roots": [pi_root], "kind": "pi"},
        {"id": PI_CLAUDE_BRIDGE, "name": PI_NAMES[PI_CLAUDE_BRIDGE], "roots": [pi_root], "kind": "pi"},
        {"id": "codex", "name": "OpenAI Codex CLI", "roots": [codex_root], "kind": "jsonl"},
        {"id": "claude", "name": "Claude Code (native)", "roots": [claude_root], "kind": "jsonl"},
        {"id": "agy", "name": "Antigravity (agy)", "roots": agy_roots or [home / ".gemini/antigravity-cli/brain"], "kind": "agy"},
        {"id": "opencode", "name": "OpenCode", "roots": [opencode_root], "kind": "opencode"},
        {"id": "cursor", "name": "Cursor Agent", "roots": [cursor_root], "kind": "cursor"},
    ]

    found: List[Dict[str, Any]] = []
    for sp in specs:
        count = 0
        latest_mtime: Optional[float] = None
        active_roots: List[Path] = []
        if sp["kind"] == "pi":
            files = pi_files[sp["id"]]
            count = len(files)
            if files:
                latest_mtime = files[0].stat().st_mtime
                active_roots.append(pi_root)
        elif sp["kind"] == "opencode":
            r = sp["roots"][0]
            db = r / "opencode.db"
            if db.exists():
                count = 1
                latest_mtime = db.stat().st_mtime
                active_roots.append(db)
            legacy = r / "storage/session"
            if legacy.exists():
                jfiles = list_recent_files(legacy, max_files, suffix=".json")
                if jfiles:
                    count += len(jfiles)
                    mt = jfiles[0].stat().st_mtime
                    latest_mtime = max(latest_mtime or 0.0, mt)
                    active_roots.append(legacy)
        elif sp["kind"] == "cursor":
            r = sp["roots"][0]
            if r.exists():
                files = [p for p in list_recent_files(r, max_files, ".jsonl") if "agent-transcripts" in str(p)]
                count = len(files)
                if files:
                    latest_mtime = files[0].stat().st_mtime
                    active_roots.append(r)
        else:
            for r in sp["roots"]:
                if r.exists():
                    files = list_recent_files(r, max_files, ".jsonl", predicate=(lambda p: not is_bridge_workdir(p)) if sp["id"] == "claude" else None)
                    if sp["kind"] == "agy":
                        files = [f for f in files if f.name in ("transcript.jsonl", "transcript_full.jsonl")]
                    if files:
                        count += len(files)
                        mt = files[0].stat().st_mtime
                        latest_mtime = max(latest_mtime or 0.0, mt)
                        active_roots.append(r)

        found.append({
            "id": sp["id"],
            "name": sp["name"],
            "detected": count > 0,
            "file_count": count,
            "latest_mtime": latest_mtime,
            "age": human_age(latest_mtime),
            "roots": active_roots if active_roots else sp["roots"],
        })

    # Sort detected agents first, most recent first, followed by undetected agents
    found.sort(key=lambda x: (not x["detected"], -(x["latest_mtime"] or 0.0)))
    return found


# =============================================================================
# SHARED REPORT BUILDER
# =============================================================================

def separated_windows(reqs, minutes, count):
    """Choose disjoint activity windows, maximizing distance in available history."""
    from bisect import bisect_left, bisect_right
    rows = sorted(reqs, key=lambda x: x["t"])
    if not rows:
        return []
    times = [r["t"] for r in rows]
    width = timedelta(minutes=minutes)
    earliest, latest = times[0], times[-1]
    # Trailing windows; the earliest full window can start at the first event.
    candidates = sorted(set([latest] + ([earliest + width] if earliest + width <= latest else []) +
                            [t for t in times if t >= earliest + width]))
    chosen = [latest]
    while len(chosen) < count:
        available = [t for t in candidates if all(abs(t-y) > width for y in chosen)]
        if not available:
            break
        anchor = max(available, key=lambda t: (min(abs(t-y) for y in chosen), -t.timestamp()))
        # Avoid choosing the very first call of a distant burst (an artificially
        # empty trailing window). Within one window of the spacing optimum,
        # prefer the sample containing the most measured requests.
        nearby = [t for t in available if abs(t-anchor) <= width]
        chosen.append(max(nearby, key=lambda t: (bisect_right(times,t)-bisect_left(times,t-width), -abs(t-anchor).total_seconds())))
    out = []
    for end in sorted(chosen):
        start = end-width
        subset = rows[bisect_left(times, start):bisect_right(times, end)]
        if subset:
            out.append((start, end, subset))
    return out


def local_schedule(sessions, now, partial=False):
    """Measure wall time, unioning overlapping sessions before splitting local dates."""
    today = now.astimezone().date()
    first = today - timedelta(days=29)
    def midnight(day):
        return datetime.combine(day, datetime.min.time()).astimezone(timezone.utc)
    start = midnight(first)
    intervals, isolated = [], 0
    for times in sessions.values():
        rows = sorted({t for t in times if start <= t <= now})
        if not rows:
            continue
        a = b = rows[0]
        for t in rows[1:] + [None]:
            if t is not None and (t-b).total_seconds() <= 120:
                b = t
                continue
            if a == b:
                isolated += 1
            if (b-a).total_seconds()<30:
                b = min(now, a+timedelta(seconds=30), midnight(a.astimezone().date()+timedelta(days=1)))
                a = max(start, b-timedelta(seconds=30))
            intervals.append((a,b))
            a = b = t
    merged = []
    for a,b in sorted(intervals):
        if merged and a <= merged[-1][1]:
            merged[-1] = (merged[-1][0],max(merged[-1][1],b))
        else:
            merged.append((a,b))
    daily = Counter()
    for a,b in merged:
        while a < b:
            day = a.astimezone().date()
            end = min(b,midnight(day+timedelta(days=1)))
            daily[day] += (end-a).total_seconds()
            a = end
    hours = sum(daily.values())/3600
    return dict(start=str(first), end=str(today), days=len(daily),
                hours=min(24,max(.01,round(hours/len(daily),2))) if daily else 0,
                total_hours=round(hours,3), isolated=isolated, partial=partial)


def read_schedule(aid, roots, cfg, cache):
    now = cfg["now"]
    is_pi = aid in PI_NAMES
    if aid in cache:
        return cache[aid]
    sessions = defaultdict(lambda: defaultdict(list))
    cutoff = now.astimezone().date()-timedelta(days=29)
    deadline = time.monotonic()+cfg["timeout"]
    partial = False
    files = []
    for root in roots:
        files.extend(list_recent_files(root, sys.maxsize, ".jsonl"))
    if aid == "agy":
        files = [p for p in files if p.name == "transcript_full.jsonl" or
                 (p.name=="transcript.jsonl" and not (p.parent/"transcript_full.jsonl").exists())]
    for path in files:
        if time.monotonic() > deadline:
            partial = True
            break
        if aid == "claude" and is_bridge_workdir(path):
            continue
        if aid == "cursor" and "agent-transcripts" not in str(path):
            continue
        try:
            if datetime.fromtimestamp(path.stat().st_mtime).date() < cutoff:
                continue
            with path.open("rb") as stream:
                for raw in stream:
                    if time.monotonic() > deadline:
                        partial = True
                        break
                    if aid == "codex" and b'token_count' not in raw:
                        continue
                    if aid not in ("codex","agy") and b'assistant' not in raw:
                        continue
                    if not cfg.get("max_history") and len(raw)>8_000_000:
                        partial = True
                        continue
                    try:
                        d = json.loads(raw)
                    except (ValueError,RecursionError):
                        partial = True
                        continue
                    if not isinstance(d,dict):
                        continue
                    m = d.get("message") if isinstance(d.get("message"),dict) else {}
                    key = aid
                    if is_pi:
                        if not is_pi_assistant(d,m):
                            continue
                        key = pi_harness(pi_message_model(d,m))
                    elif aid == "codex":
                        payload = d.get("payload") if isinstance(d.get("payload"),dict) else d
                        if (payload.get("type") or d.get("type"))!="token_count" or not payload.get("info"):
                            continue
                        m = payload
                    elif aid == "claude":
                        if d.get("type")!="assistant" or is_bridge_workdir(d.get("cwd")):
                            continue
                    elif aid=="agy" and str(d.get("source")).upper()!="MODEL":
                        continue
                    elif aid=="cursor" and (d.get("role") or m.get("role"))!="assistant":
                        continue
                    t=parse_ts(d.get("timestamp") or m.get("timestamp") or d.get("created_at") or d.get("createdAt"))
                    if t and t<=now and t.astimezone().date()>=cutoff:
                        sessions[key][path].append(t)
        except OSError:
            partial = True
    for key in (PI_NAMES if is_pi else [aid]):
        cache[key] = local_schedule(sessions[key],now,partial)
    return cache[aid]


def activity_mix(reqs):
    """Union of short, same-model intervals per session, before sampling."""
    sessions = defaultdict(list)
    for r in reqs:
        sessions[r["session"]].append((r["t"], r["model"]))
    edges = defaultdict(Counter)
    changes = Counter()
    for rows in sessions.values():
        rows.sort(key=lambda r: r[0])
        for (start, a), (end, b) in zip(rows, rows[1:]):
            if a != b:
                changes[a, b] += 1
            elif 0 < (end - start).total_seconds() <= 120:
                edges[start][a] += 1
                edges[end][a] -= 1
    live, durations = Counter(), Counter()
    previous = None
    for t in sorted(edges):
        if live:
            durations[tuple(sorted(live))] += (t - previous).total_seconds()
        live += edges[t]
        previous = t
    return {"intervals": [{"models": list(keys), "seconds": seconds}
                          for keys, seconds in durations.items()],
            "changes": [{"from": a, "to": b, "count": n} for (a,b),n in changes.items()],
            "max_gap_seconds": 120}


def schedule_shares(reports):
    groups = defaultdict(dict)
    for key, r in reports.items():
        if projection_eligible(r):
            groups[r.get("harness_id", key)][key] = r
    shares = {}
    for group in groups.values():
        names = {k: v.get("activity_model") for k,v in group.items()}
        intervals = next(iter(group.values())).get("activity_mix", {}).get("intervals", [])
        seconds = Counter()
        total = 0
        for row in intervals:
            active = [k for k,m in names.items() if m in row["models"]]
            if active:
                total += row["seconds"]
                for key in active:
                    seconds[key] += row["seconds"]
        reliable = all(seconds[k] >= 30 for k in group)
        for key in group:
            shares[key] = seconds[key]/total if reliable else 1/len(group)
    return shares


def quarantine(rows):
    # Sliding window per session and model. Keep counts but discard replay-like events.
    groups = defaultdict(list)
    for r in rows:
        groups[r["session"],r["model"]].append(r)
    bad = set()
    for group in groups.values():
        if len(group)<50:
            continue
        group.sort(key=lambda r:r["t"])
        through = -1
        for i in range(49,len(group)):
            if (group[i]["t"]-group[i-49]["t"]).total_seconds()<=1:
                bad.update(map(id,group[max(through+1,i-49):i+1]))
                through=i
    return [r for r in rows if id(r) not in bad],Counter(r["model"] for r in rows if id(r) in bad)


def active_usage(rows):
    sessions=defaultdict(list)
    for r in rows:
        sessions[r["session"]].append(r["t"])
    spans=[]
    for times in sessions.values():
        times.sort()
        start=last=times[0]
        for t in times[1:]+[None]:
            if t is not None and (t-last).total_seconds()<=120:
                last=t
                continue
            spans.append((start,max(last,start+timedelta(seconds=30))))
            start=last=t
    end=None
    seconds=0
    for a,b in sorted(spans):
        seconds+=max(0,(b-max(a,end or a)).total_seconds())
        end=max(b,end or b)
    return dict(minutes=seconds/60,requests=len(rows),fresh_input=sum(r["f"] for r in rows),
                cache_write=sum(r["w"] for r in rows),cached_input=sum(r["c"] for r in rows),
                output=sum(r["o"] for r in rows))


def month_start(now):
    day=now.astimezone().date()-timedelta(days=29)
    return datetime.combine(day,datetime.min.time()).astimezone(timezone.utc)


def off_peak(t):
    t=t.astimezone(timezone.utc)
    return t.weekday()>=5 or not 12<=t.hour<18


def merge_events(reqs):
    """Deduplicate before any windows, rates, session spans or billing are computed."""
    seen={}
    skipped=Counter()
    result=[]
    for row in reqs:
        key=row.pop("_event_id",None)
        if key is not None:
            if key in seen:
                skipped[row["model"]]+=1
                idx=seen[key]
                if row["o"]>result[idx]["o"]:
                    result[idx]=row
                continue
            seen[key]=len(result)
        result.append(row)
    if skipped:
        result.sort(key=lambda r:r["t"])
    return result,skipped


def cache_outliers(rows):
    """Mark only write-heavy calls in sustained rewrite windows."""
    groups=defaultdict(list)
    for r in rows:
        groups[(r["session"],r["model"])].append(r)
    bad=set()
    for group in groups.values():
        if len(group)<20: continue
        group.sort(key=lambda r:r["t"])
        writes=total=heavy=0
        through=-1
        for i,r in enumerate(group):
            for x,sign in ((r,1),(group[i-20],-1)) if i>=20 else ((r,1),):
                size=x["f"]+x["c"]+x["w"]
                total+=sign*size
                writes+=sign*x["w"]
                heavy+=sign*(x["w"]>x["c"]+x["f"])
            if i>=19 and heavy>=16 and writes>=1_000_000 and writes*5>=total*4:
                for x in group[max(through+1,i-19):i+1]:
                    if x["w"]>x["c"]+x["f"]: bad.add(id(x))
                through=i
    return bad


def recent_usage(rows,now,agent):
    start=month_start(now)
    rows=[r for r in rows if start<=r["t"]<=now]
    result=usage_summary(rows,now,agent)
    bad=cache_outliers(rows)
    if bad:
        removed=[r for r in rows if id(r) in bad]
        clean=usage_summary([r for r in rows if id(r) not in bad],now,agent)
        result["cache_anomaly"]=dict(requests=len(bad),sessions=len({r["session"] for r in removed}),
            cache_write=sum(r["w"] for r in removed),cached_input=sum(r["c"] for r in removed),
            input_tokens=sum(r["c"]+r["w"]+r["f"] for r in removed),
            start_utc=min(r["t"] for r in removed).isoformat(),end_utc=max(r["t"] for r in removed).isoformat())
        result["without_cache_anomalies"]=clean
    return result


def projection_usage(report):
    a=report.get("last_30_days")
    if a and report.get("skip_cache_anomalies",True):
        return a.get("without_cache_anomalies",a)
    return a


def usage_summary(rows,now,agent):
    start=month_start(now)
    rows=[r for r in rows if start<=r["t"]<=now]
    stats=active_usage(rows)
    sessions=defaultdict(list)
    by_minute=defaultdict(lambda:[0,0])
    days=set()
    api=0.0
    ollama_usage=0.0
    priced=off=off_input=0
    for r in rows:
        t=r["t"]
        days.add(t.astimezone().date())
        sessions[r["session"]].append(t)
        count=r["c"]+r["f"]+r["w"]
        pair=by_minute[int(t.timestamp()//60)]
        pair[0]+=1
        pair[1]+=count
        outside=off_peak(t)
        if "deepseek-v4.1-flash" in r["model"].lower() and "1214" in r["model"]:
            ollama_usage+=((r["f"]+r["w"])*.30+r["c"]*.006+r["o"]*1.20)*(.5 if outside else 1)/1e6
        if outside:
            off+=1
            off_input+=count
        q=estimate_frontier_cost(r["model"],r["f"],r["c"],r["w"],r["o"])
        if q is not None:
            api+=q["total"]
            priced+=1
    spans=[]
    for name,times in sessions.items():
        sid=hashlib.sha256((agent+"/"+name).encode()).hexdigest()[:20]
        times.sort()
        a=b=times[0]
        for t in times[1:]+[None]:
            if t is not None and (t-b).total_seconds()<=120:
                b=t
                continue
            spans.append(dict(session=sid,start_utc=a.isoformat(),
                              end_utc=max(b,a+timedelta(seconds=30)).isoformat()))
            a=b=t
    stats.update(ollama_repriced_usd=ollama_usage or None,start_utc=start.isoformat(),end_utc=now.isoformat(),
                 session_spans=spans,session_count=len(sessions),distinct_days=len(days),
                 largest_session_calls=max(map(len,sessions.values()),default=0),
                 input_tokens=stats["fresh_input"]+stats["cache_write"]+stats["cached_input"],
                 offpeak_requests=off,offpeak_input_tokens=off_input,
                 api_value_usd=api if priced else None,priced_requests=priced,
                 minute_bins=[[k,*by_minute[k]] for k in sorted(by_minute)])
    return stats


def overlap_peak(values):
    # A model switch in one session must not create another concurrent session.
    edges=[]
    for a in values:
        for span in a["session_spans"]:
            for key,sign in [("start_utc",1),("end_utc",-1)]:
                edges.append((datetime.fromisoformat(span[key]),sign,span["session"]))
    active=Counter()
    peak=0
    for t,sign,key in sorted(edges):
        active[key]+=sign
        if not active[key]:
            del active[key]
        peak=max(peak,len(active))
    return peak


def rolling_max(bins,width):
    left=0
    total=best=0
    for minute,value in bins:
        total+=value
        while bins[left][0]<=minute-width:
            total-=bins[left][1]
            left+=1
        best=max(best,total)
    return best


def go_split(cost,api,plan):
    # Allocate each minute proportionally at the boundary of a cap.
    used=week_used=short=extra=0.
    week=reset=None
    q=plan["allowance"]
    for minute,value in cost:
        if value<=0: continue
        w=(minute+4320)//10080
        if w!=week: week,week_used=w,0.
        if reset is None or minute>=reset: short,reset=0.,None
        take=max(0.,min(value,q-used,q*plan["cap_week_pct"]-week_used,q*plan["cap_5h_pct"]-short))
        if take and reset is None: reset=minute+300
        used+=take
        week_used+=take
        short+=take
        extra+=api[minute]*(1-take/value)
    return dict(covered=used,api=extra)


def replay(entries,sample,mode,manual_off=None):
    """Replay observed calls. Only the explicit reference example uses elapsed pace."""
    n=sample["requests"]
    input_sum=sample["fresh_input"]+sample["cached_input"]+sample["cache_write"]
    hit=sample["cached_input"]/input_sum if input_sum else 0
    per_output=sample["output"]/n
    per_in=input_sum/n
    counts=defaultdict(lambda:[0.,0.])
    usage=[]
    api=hours=0
    for a,scale in entries:
        if not a["requests"] or not scale:
            continue
        usage.append(a)
        api+=(a["api_value_usd"] or 0)*scale
        hours+=a["minutes"]/60*scale
        if mode=="reference":
            scale*=a["minutes"]*n/sample["minutes"]/a["requests"]
        for minute,calls,tokens in a["minute_bins"]:
            pair=counts[minute]
            pair[0]+=calls*scale
            pair[1]+=(calls*per_in if mode in ("pooled","reference") else tokens)*scale
    calls=inputs=off_calls=off_input=0
    cost=[]
    api_cost={}
    oc=CLOUD_PROVIDERS_CATALOG[3]
    con=oc["console"]
    for minute in sorted(counts):
        c,i=counts[minute]
        flag=(manual_off if manual_off is not None else float(minute%1440<720 or minute%1440>=1080 or (minute//1440+3)%7>=5))
        calls+=c
        inputs+=i
        off_calls+=flag*c
        off_input+=flag*i
        api_cost[minute]=(i*((1-hit)*con["in"]+hit*con["cache"])+c*per_output*con["out"])/1e6
        cost.append((minute,(i*((1-hit)*.30+hit*.006)+c*per_output*1.20)*(1-.5*flag)/1e6))
    return dict(calls=calls,inputs=inputs,off_calls=off_calls,off_input=off_input,
                fresh=inputs*(1-hit),cached=inputs*hit,output=calls*per_output,
                hours=hours,api=api,slots=overlap_peak(usage),go_5h=rolling_max(cost,300),
                go_splits={p["id"]:go_split(cost,api_cost,p) for p in oc["plans"]},go_week=rolling_max(cost,10080),usage_usd=sum(v for _,v in cost))


def sampled_model_reports(agent_id, agent_name, sessions_root, files_checked, scanned_bytes,
                          timed_out, elapsed_s, reqs, cfg, tokens_estimated):
    by_model = defaultdict(list)
    for r in reqs:
        by_model[r["model"]].append(r)
    cutoff=month_start(cfg["now"])
    mix=activity_mix([r for r in reqs if r["t"]>=cutoff])
    count = cfg["sample_windows"]
    minutes = cfg["minutes"]
    latest_activity = max((r["t"] for r in reqs), default=None)
    basic_cfg = {**cfg, "all": False, "sample_windows": 0,"_sample_child":True}
    out = []
    for model, rows in sorted(by_model.items(), key=lambda item: max(r["t"] for r in item[1]), reverse=True):
        active=active_usage(rows)
        if cfg.get("max_history"):
            rows.sort(key=lambda r:r["t"])
            seconds=active["minutes"]*60
            model_last = rows[-1]["t"]
            active_cfg = {**basic_cfg, "effective_minutes_override": seconds/60}
            report = build_report(agent_id,agent_name,sessions_root,files_checked,scanned_bytes,
                timed_out,elapsed_s,model_last,rows[0]["t"],model_last,rows,
                Counter(),Counter(),Counter(),0,active_cfg,tokens_estimated)
            report["window"].update(mode="max_history",rate_method="total_per_active_minute",
                                    active_span_s=seconds)
            report.update(activity_model=model,activity_mix=mix,harness_id=agent_id,
                          historical_model=latest_activity-model_last>timedelta(days=30))
            report["default_selected"]=not report["historical_model"] and "deepseek-v4.1-flash" not in model.lower()
            report["tools"]["available"]=False
            report["sample_notes"]="All scanned requests for this model. Rates use active time. Isolated requests count as 30 seconds."
            report["active_usage"]=active
            out.append(report)
            continue
        windows = separated_windows(rows, minutes, count)
        if not windows:
            continue
        model_last = max(r["t"] for r in rows)
        samples = []
        joined = []
        for start, end, subset in windows:
            joined.extend(subset)
            sr = build_report(agent_id, agent_name, sessions_root, files_checked, scanned_bytes,
                              timed_out, elapsed_s, model_last, start, end, subset,
                              Counter(), Counter(), Counter(), 0, basic_cfg, tokens_estimated)
            samples.append(sr)
        aggregate_cfg = {**basic_cfg, "effective_minutes_override": minutes * len(samples)}
        report = build_report(agent_id, agent_name, sessions_root, files_checked, scanned_bytes,
                              timed_out, elapsed_s, model_last, windows[0][0], windows[-1][1], joined,
                              Counter(), Counter(), Counter(), 0, aggregate_cfg, tokens_estimated)
        # Representative window selected by median total-token volume. For two
        # samples average their rates; keep observed totals separate from projections.
        ranked = sorted(samples, key=lambda v: v["totals"]["total_tokens"])
        middle = ranked[len(ranked)//2]
        if len(ranked) % 2:
            selected = [middle]
        else:
            selected = ranked[len(ranked)//2-1:len(ranked)//2+1]
        report["rates"] = {k: round(statistics.mean(v["rates"][k] for v in selected), 3)
                           for k in middle["rates"] if isinstance(middle["rates"][k], (float, int))}
        report["rates"]["inter_request_gap_s"] = None
        if report["equiv_costs"]:
            report["equiv_costs"]["extrapolated_per_hour_usd"] = round(statistics.mean(v["equiv_costs"]["extrapolated_per_hour_usd"] for v in selected), 4)
        known_hours = [v["pricing_coverage"]["known_api_value_per_hour_usd"] for v in selected]
        report["pricing_coverage"]["known_api_value_per_hour_usd"] = round(statistics.mean(known_hours),4) if all(v is not None for v in known_hours) else None
        if report["costs"] and all(v["costs"] for v in selected):
            report["costs"]["extrapolated_per_hour_usd"] = round(statistics.mean(v["costs"]["extrapolated_per_hour_usd"] for v in selected), 4)
        report["window"].update({"mode": "distributed_samples", "active_span_s": None,
                                 "sample_count": len(samples), "requested_samples": count,
                                 "sample_minutes": minutes, "rate_method": "median_token_volume_window" if len(samples)%2 else "average_middle_windows",
                                 "samples": [{"start_utc": v["window"]["start_utc"], "end_utc": v["window"]["end_utc"], 
                                              "requests": v["totals"]["requests"], "total_tokens": v["totals"]["total_tokens"],
                                              "api_value_usd": (v["equiv_costs"] or {}).get("total_usd"),
                                              "used_for_projection": any(v is u for u in selected)} for v in samples]})
        report.update(activity_model=model, activity_mix=mix)
        report["harness_id"] = agent_id
        report["historical_model"] = model_last != latest_activity and latest_activity-model_last > timedelta(minutes=minutes)
        report["default_selected"] = not report["historical_model"] and "deepseek-v4.1-flash" not in model.lower()
        report["tools"]["available"] = False
        report["sample_notes"] = "Tool counts are not attributed to distributed model windows. Current authentication is a hint, not proof of historical billing."
        report["active_usage"]=active
        out.append(report)
    for report in out:
        recent=recent_usage(by_model[report["activity_model"]],cfg["now"],agent_id)
        report["last_30_days"]=recent
        report["historical_model"]=not recent["requests"]
    return out


def build_report(
    agent_id: str,
    agent_name: str,
    sessions_root: str,
    files_checked: int,
    scanned_bytes: int,
    timed_out: bool,
    elapsed_s: float,
    last_ts: Optional[datetime],
    start_t: Optional[datetime],
    end_t: Optional[datetime],
    reqs: List[Dict[str, Any]],
    tool_by_name: Counter,
    tool_by_cat: Counter,
    stop_reasons: Counter,
    compactions: int,
    cfg: Dict[str, Any],
    tokens_estimated: bool = False,
) -> Dict[str, Any]:
    if "single_file" in cfg:
        return dict(events=reqs,size=scanned_bytes,root=sessions_root,last=last_ts,
                    tools=tool_by_name,categories=tool_by_cat,stops=stop_reasons,
                    compactions=compactions,scan={},totals={"requests":len(reqs)})
    if not cfg.get("_clean"):
        reqs,duplicates=merge_events(reqs)
        cfg["dedup_counts"]=dict(duplicates)
        clean, rejected = quarantine(reqs)
        cfg={**cfg,"_clean":True}
        if rejected:
            result=build_report(agent_id,agent_name,sessions_root,files_checked,scanned_bytes,
                timed_out,elapsed_s,max((r["t"] for r in clean),default=None),start_t,end_t,clean,
                tool_by_name,tool_by_cat,stop_reasons,compactions,cfg,tokens_estimated)
            parts=result.get("_sampled_reports",[result])
            for item in parts:
                model=item.get("activity_model")
                item["timestamp_exclusions"]=dict(rejected)
                item["invalid_timestamps"]=not item["totals"]["requests"]
            if "_sampled_reports" in result:
                result.update(parts[0])
            return result
    if cfg.get("sample_windows") and "schedule_cache" in cfg:
        sessions=defaultdict(list)
        for r in reqs:
            sessions[r["session"]].append(r["t"])
        cfg["schedule_cache"][agent_id]=local_schedule(sessions,cfg["now"],bool(not cfg.get("max_history") or cfg.get("model_filter") or cfg.get("read_errors") or timed_out))
    if cfg.get("sample_windows") and reqs:
        reports = sampled_model_reports(agent_id, agent_name, sessions_root, files_checked, scanned_bytes,
                                        timed_out, elapsed_s, reqs, cfg, tokens_estimated)
        if reports:
            return {**reports[0], "_sampled_reports": reports}
    n = len(reqs)
    tot_c = sum(r["c"] for r in reqs)
    tot_f = sum(r["f"] for r in reqs)
    tot_w = sum(r["w"] for r in reqs)
    tot_o = sum(r["o"] for r in reqs)
    tot_in = tot_c + tot_f + tot_w
    tot_all = tot_in + tot_o

    gaps_s = [(reqs[i]["t"] - reqs[i - 1]["t"]).total_seconds() for i in range(1, n)] if n >= 2 else []
    active_span_s = (reqs[-1]["t"] - reqs[0]["t"]).total_seconds() if n >= 2 else 0.0
    effective_min = cfg.get("effective_minutes_override") or (max(30,active_span_s)/60 if cfg["all"] and n else max(cfg["minutes"], 1e-9))

    # Logged cost vs estimated API-equivalent cost
    logged_rows = [r["cost"] for r in reqs if r["cost"] is not None and r["cost"]["total"] > 0]
    equiv_rows = [
        estimate_frontier_cost(r["model"], r["f"], r["c"], r["w"], r["o"])
        for r in reqs
    ]

    costs_block = None
    if logged_rows:
        c_tot = sum(x["total"] for x in logged_rows)
        costs_block = {
            "source": "logged",
            "logged_requests": len(logged_rows),
            "total_usd": round(c_tot, 6),
            "input_usd": round(sum(x["input"] for x in logged_rows), 6),
            "output_usd": round(sum(x["output"] for x in logged_rows), 6),
            "cache_read_usd": round(sum(x["cache_read"] for x in logged_rows), 6),
            "cache_write_usd": round(sum(x["cache_write"] for x in logged_rows), 6),
            "per_request_usd": round(c_tot / len(logged_rows), 6),
            "extrapolated_per_hour_usd": round(c_tot * (60.0 / effective_min), 4),
        }

    equiv_cost_block = None
    if equiv_rows and all(x is not None for x in equiv_rows):
        ec_tot = sum(x["total"] for x in equiv_rows)
        equiv_cost_block = {
            "source": "model_owner_public_api",
            "total_usd": round(ec_tot, 6),
            "input_usd": round(sum(x["input"] for x in equiv_rows), 6),
            "output_usd": round(sum(x["output"] for x in equiv_rows), 6),
            "cache_read_usd": round(sum(x["cache_read"] for x in equiv_rows), 6),
            "cache_write_usd": round(sum(x["cache_write"] for x in equiv_rows), 6),
            "per_request_usd": round(ec_tot / len(equiv_rows), 6),
            "extrapolated_per_hour_usd": round(ec_tot * (60.0 / effective_min), 4),
        }

    priced = [(r, x) for r, x in zip(reqs, equiv_rows) if x is not None]
    known_total = sum(x["total"] for _, x in priced)
    pricing_coverage = {
        "priced_requests": len(priced), "total_requests": n,
        "priced_tokens": sum(r["c"]+r["f"]+r["w"]+r["o"] for r,_ in priced),
        "unpriced_models": sorted({r["model"] for r,x in zip(reqs,equiv_rows) if x is None}),
        "known_api_value_usd": round(known_total,6) if priced else None,
        "known_api_value_per_hour_usd": round(known_total*60/effective_min,4) if priced else None,
    }
    by_model = defaultdict(lambda: {"requests": 0, "cached": 0, "fresh": 0, "cache_write": 0, "output": 0, "cost": 0.0, "equiv_cost": 0.0, "ctx": []})
    by_session = defaultdict(lambda: {"requests": 0, "cached": 0, "fresh": 0, "cache_write": 0, "output": 0, "cost": 0.0, "equiv_cost": 0.0, "max_ctx": 0})
    for r, eq in zip(reqs, equiv_rows):
        cost_tot = r["cost"]["total"] if r["cost"] else 0.0
        bm = by_model[r["model"]]
        bm["requests"] += 1
        bm["cached"] += r["c"]
        bm["fresh"] += r["f"]
        bm["cache_write"] += r["w"]
        bm["output"] += r["o"]
        bm["cost"] += cost_tot
        bm["equiv_cost"] += eq["total"] if eq else 0
        bm["priced"] = bm.get("priced", 0) + int(eq is not None)
        bm["ctx"].append(r["ctx"])

        bs = by_session[r["session"]]
        bs["requests"] += 1
        bs["cached"] += r["c"]
        bs["fresh"] += r["f"]
        bs["cache_write"] += r["w"]
        bs["output"] += r["o"]
        bs["cost"] += cost_tot
        bs["equiv_cost"] += eq["total"] if eq else 0
        bs["priced"] = bs.get("priced", 0) + int(eq is not None)
        if r["ctx"] > bs["max_ctx"]:
            bs["max_ctx"] = r["ctx"]

    models_out = {}
    for mk, bm in sorted(by_model.items(), key=lambda kv: kv[1]["requests"], reverse=True):
        minp = bm["cached"] + bm["fresh"] + bm["cache_write"]
        models_out[mk] = {
            "requests": bm["requests"],
            "cached_tokens": bm["cached"],
            "fresh_tokens": bm["fresh"],
            "cache_write_tokens": bm["cache_write"],
            "output_tokens": bm["output"],
            "mean_context": round(minp / bm["requests"]) if bm["requests"] else None,
            "max_context": max(bm["ctx"]) if bm["ctx"] else None,
            "cache_hit_pct": round(100.0 * bm["cached"] / minp, 3) if minp else None,
            "cost_usd": round(bm["cost"], 6) if logged_rows else None,
            "equiv_cost_usd": round(bm["equiv_cost"], 6) if bm.get("priced") == bm["requests"] else None,
            "pricing_reference": model_reference(mk),
        }

    sessions_out = {
        sf: {
            "requests": bs["requests"],
            "total_input_tokens": bs["cached"] + bs["fresh"] + bs["cache_write"],
            "fresh_tokens": bs["fresh"],
            "output_tokens": bs["output"],
            "max_context": bs["max_ctx"],
            "cost_usd": round(bs["cost"], 6) if logged_rows else None,
            "equiv_cost_usd": round(bs["equiv_cost"], 6) if bs.get("priced") == bs["requests"] else None,
        }
        for sf, bs in sorted(by_session.items(), key=lambda kv: kv[1]["requests"], reverse=True)
    }

    return {
        "agent": agent_id,
        "deduplicated_messages": cfg.get("dedup_counts",{}),
        "last_30_days":recent_usage(reqs,cfg["now"],agent_id) if not cfg.get("effective_minutes_override") and not cfg.get("_sample_child") else None,
        "active_usage": active_usage(reqs) if not cfg.get("effective_minutes_override") else None,
        "agent_name": agent_name,
        "tokens_estimated": tokens_estimated,
        "scan": {
            "sessions_root": sessions_root,
            "files_checked": files_checked,
            "scanned_mb": round(scanned_bytes / 1048576.0, 2),
            "timed_out": timed_out,
            "elapsed_s": round(elapsed_s, 2),
        },
        "window": {
            "mode": "all_scanned" if cfg["all"] else f"last_{cfg['minutes']:g}m",
            "anchor": cfg["anchor"],
            "model_filter": cfg["model_filter"] or None,
            "effective_minutes": round(effective_min, 3),
            "last_event_utc": last_ts.isoformat() if last_ts else None,
            "start_utc": start_t.isoformat() if start_t else None,
            "end_utc": end_t.isoformat() if end_t else None,
            "active_span_s": round(active_span_s, 2),
        },
        "totals": {
            "requests": n,
            "cached_tokens": tot_c,
            "fresh_tokens": tot_f,
            "cache_write_tokens": tot_w,
            "total_input_tokens": tot_in,
            "output_tokens": tot_o,
            "total_tokens": tot_all,
            "compactions": compactions,
        },
        "rates": {
            "requests_per_min": round(n / effective_min, 2) if n else 0.0,
            "fresh_tokens_per_min": round(tot_f / effective_min, 1) if n else 0.0,
            "cached_tokens_per_min": round(tot_c / effective_min, 1) if n else 0.0,
            "cache_write_per_min": round(tot_w / effective_min, 1) if n else 0.0,
            "output_tokens_per_min": round(tot_o / effective_min, 1) if n else 0.0,
            "total_input_per_min": round(tot_in / effective_min, 1) if n else 0.0,
            "inter_request_gap_s": stats_summary(gaps_s),
        },
        "cache": {
            "cache_hit_pct": round(100.0 * tot_c / tot_in, 3) if tot_in else None,
            "fresh_share_pct": round(100.0 * tot_f / tot_in, 3) if tot_in else None,
            "cache_write_share_pct": round(100.0 * tot_w / tot_in, 3) if tot_in else None,
            "zero_cache_requests": sum(1 for r in reqs if r["c"] == 0),
        },
        "per_request": {
            "context_tokens": stats_summary([r["ctx"] for r in reqs]),
            "fresh_tokens": stats_summary([r["f"] for r in reqs]),
            "cache_write_tokens": stats_summary([r["w"] for r in reqs]),
            "output_tokens": stats_summary([r["o"] for r in reqs]),
            "context_growth_in_window": (reqs[-1]["ctx"] - reqs[0]["ctx"]) if n >= 2 else 0,
        },
        "costs": costs_block,
        "equiv_costs": equiv_cost_block,
        "pricing_coverage": pricing_coverage,
        "tools": {
            "total_calls": sum(tool_by_name.values()),
            "calls_per_request": round(sum(tool_by_name.values()) / n, 2) if n else 0.0,
            "by_name": dict(tool_by_name.most_common(20)),
            "by_category": dict(tool_by_cat.most_common()),
        },
        "stop_reasons": dict(stop_reasons.most_common()),
        "by_model": models_out,
        "by_session": sessions_out,
    }


# =============================================================================
# PER-HARNESS ANALYZERS
# =============================================================================

def analyze_pi(roots: List[Path], cfg: Dict[str, Any], harness: str = PI_NATIVE) -> Dict[str, Any]:
    t0 = time.monotonic()
    root = roots[0]
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    tail_bytes = int(cfg["tail_mb"] * 1024 * 1024) if cfg["tail_mb"] > 0 else 0
    if "single_file" in cfg:
        files=[cfg["single_file"]]
    else:
        files = list_recent_files(root, cfg["max_files"], ".jsonl", spread=bool(cfg.get("sample_windows")))
        if can_batch(cfg,files):
            return batch_scan(harness,roots,files,cfg,t0)


    raw_events = []
    last_ts = None
    scanned_bytes = 0
    timed_out = False

    for path,lines,nbytes in scan_inputs(files,tail_bytes,cfg.get("label","Reading logs"),cfg):
        if time.monotonic() - t0 > cfg["timeout"]:
            timed_out = True
            break
        scanned_bytes += nbytes
        last_harness = None
        for raw in lines:
            if not cfg.get("max_history") and len(raw) > 8_000_000:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            m = d.get("message") if isinstance(d.get("message"), dict) else {}
            t = parse_ts(d.get("timestamp") or m.get("timestamp"))
            if not t or t > now:
                continue
            model_key = pi_message_model(d, m)
            dtype = d.get("type")
            is_assistant = is_pi_assistant(d, m)
            if is_assistant:
                last_harness = pi_harness(model_key)
                if last_harness != harness:
                    continue
                worker_model(model_key)
                if match_model(model_key, cfg["model_filter"]) and (last_ts is None or t > last_ts):
                    last_ts = t
            elif dtype in ("compaction", "compacted") or d.get("subtype") == "compact_boundary":
                # Never assign one compaction to both views of the same session.
                if last_harness != harness:
                    continue
            else:
                continue
            if cfg.get("max_history"):
                d={k:d[k] for k in ("type","subtype","usage","id","stopReason") if k in d}
                m={k:m[k] for k in ("role","usage","id","stopReason","stop_reason") if k in m}
            raw_events.append((t, path.name, d, m, model_key))

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)
    raw_events.sort(key=lambda x: x[0])

    reqs = []
    seen_msgs, seen_calls = set(), set()
    tool_by_name, tool_by_cat, stop_reasons = Counter(), Counter(), Counter()
    compactions = 0

    for t, session_file, d, m, model_key in raw_events:
        if end_t is None:
            break
        if start_t is not None and (t < start_t or t > end_t):
            continue
        dtype = d.get("type")
        if dtype in ("compaction", "compacted") or d.get("subtype") == "compact_boundary":
            compactions += 1
            continue
        is_assistant = dtype == "assistant" or (dtype == "message" and m.get("role") == "assistant")
        if not is_assistant or not match_model(model_key, cfg["model_filter"]):
            continue

        for b in (m.get("content") or []):
            if isinstance(b, dict) and b.get("type") in ("toolCall", "tool_use"):
                cid = b.get("id")
                ck = (session_file, cid) if cid else None
                if ck and ck in seen_calls:
                    continue
                if ck:
                    seen_calls.add(ck)
                tname = str(b.get("name") or "unknown")
                targs = b.get("arguments", b.get("input"))
                tool_by_name[tname] += 1
                tool_by_cat[classify_tool(tname, targs)] += 1

        u = m.get("usage") or d.get("usage")
        if not isinstance(u, dict):
            continue
        mid = d.get("id") or m.get("id")
        mk = (session_file, mid) if mid else None
        if mk and mk in seen_msgs:
            continue
        if mk:
            seen_msgs.add(mk)

        c = num(u, "cacheRead", "cache_read_input_tokens", "cached_input_tokens")
        f = num(u, "input", "input_tokens")
        w = num(u, "cacheWrite", "cache_creation_input_tokens")
        o = num(u, "output", "output_tokens")
        if (c + f + w + o) == 0:
            continue

        sr = str(m.get("stopReason") or d.get("stopReason") or m.get("stop_reason") or "unknown")
        stop_reasons[sr] += 1
        reqs.append({
            "_event_id": ("pi",session_file,mid) if mid else None,
            "t": t, "session": session_file, "model": model_key,
            "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w, "cost": extract_cost(u),
        })

    return build_report(
        harness, PI_NAMES[harness], str(root), len(files), scanned_bytes, timed_out,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        tool_by_name, tool_by_cat, stop_reasons, compactions, cfg,
    )


def analyze_pi_claude(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    return analyze_pi(roots, cfg, PI_CLAUDE_BRIDGE)


def route_hint(owner,*records):
    """Keep only a coarse route tag. Never copy a URL or credentials into the report."""
    for row in records:
        auth=str(row.get("auth_mode") or row.get("authMethod") or row.get("auth_type") or "").lower()
        if auth in ("api_key","api-key","apikey","api"):
            return "api"
        route=row.get("model_provider") or row.get("provider") or row.get("providerID")
        if isinstance(route,str) and route:
            if route.lower() in (owner, "openai-codex" if owner=="openai" else owner):
                return "native"
            return "ollama" if "ollama" in route.lower() else "external"
    return None


def routed_model(name,route):
    if route in ("external","api","ollama"):
        return route+"/"+name
    return name


def analyze_codex(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    t0 = time.monotonic()
    root = roots[0]
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    tail_bytes = int(cfg["tail_mb"] * 1024 * 1024) if cfg["tail_mb"] > 0 else 0
    if "single_file" in cfg:
        files=[cfg["single_file"]]
    else:
        files = list_recent_files(root, cfg["max_files"], ".jsonl", spread=bool(cfg.get("sample_windows")))
        if can_batch(cfg,files):
            return batch_scan('codex',roots,files,cfg,t0)


    raw_events = []
    last_ts = None
    scanned_bytes = 0
    timed_out = False

    for path,lines,nbytes in scan_inputs(files,tail_bytes,cfg.get("label","Reading logs"),cfg):
        if time.monotonic() - t0 > cfg["timeout"]:
            timed_out = True
            break
        scanned_bytes += nbytes
        current_model = "gpt-codex"
        current_route = None
        prev_total = None
        session=path.name
        for raw in lines:
            if not cfg.get("max_history") and len(raw) > 8_000_000:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            payload = d.get("payload") if isinstance(d.get("payload"), dict) else d
            if d.get("type")=="session_meta" and payload.get("id"):
                session=str(payload["id"])
            current_route = route_hint("openai",payload,d) or current_route
            for k in ("model", "model_name"):
                if isinstance(payload.get(k), str) and payload[k]:
                    current_model = payload[k]
                    worker_model(current_model)

            t = parse_ts(d.get("timestamp") or payload.get("timestamp") or d.get("created_at"))
            if not t or t > now:
                continue

            ev_type = payload.get("type") or d.get("type") or ""
            parsed_usage = None
            if ev_type == "token_count" and isinstance(payload.get("info"), dict):
                info = payload["info"]
                total=info.get("total_token_usage")
                last=info.get("last_token_usage")
                cur=None
                if isinstance(total,dict) and any(k in total for k in ("input_tokens","prompt_tokens","output_tokens","completion_tokens","total_tokens")):
                    cur=(num(total,"input_tokens","prompt_tokens"),num(total,"cached_input_tokens"),
                         num(total,"output_tokens","completion_tokens"),num(total,"total_tokens"))
                    if not any(cur):
                        cur=None
                if cur is not None and cur==prev_total:
                    cfg["repeats"]=cfg.get("repeats",0)+1
                    continue
                if isinstance(last,dict) and any(num(last,k) for k in ("input_tokens","prompt_tokens","cached_input_tokens","output_tokens","completion_tokens")):
                    inp=num(last,"input_tokens","prompt_tokens")
                    c=num(last,"cached_input_tokens")
                    o=num(last,"output_tokens","completion_tokens")
                    parsed_usage=(c,inp-c if inp>=c else inp,0,o,extract_cost(last))
                elif cur is not None:
                    prev=prev_total or (0,0,0,0)
                    if cur[0]<prev[0] or cur[2]<prev[2]:
                        prev=(0,0,0,0)
                    inp,c,o=[max(0,cur[i]-prev[i]) for i in range(3)]
                    if inp+c+o:
                        parsed_usage=(c,max(0,inp-c),0,o,extract_cost(total))
                prev_total=cur
                if parsed_usage:
                    identity=("codex",session,t,cur or parsed_usage[:4])
                    parsed_usage=(*parsed_usage,identity)

            if parsed_usage and match_model(current_model, cfg["model_filter"]):
                if last_ts is None or t > last_ts:
                    last_ts = t
            if cfg.get("max_history"):
                if not parsed_usage:
                    continue
                payload={}
            raw_events.append((t, session, ev_type, payload, routed_model(current_model,current_route), parsed_usage))

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)
    raw_events.sort(key=lambda x: x[0])

    reqs = []
    seen_calls = set()
    tool_by_name, tool_by_cat, stop_reasons = Counter(), Counter(), Counter()
    compactions = 0

    for t, session_file, ev_type, payload, model_key, parsed_usage in raw_events:
        if end_t is None:
            break
        if start_t is not None and (t < start_t or t > end_t):
            continue
        if ev_type in ("context_compacted", "compaction", "compacted"):
            compactions += 1
            continue
        if not match_model(model_key, cfg["model_filter"]):
            continue
        if ev_type in ("function_call", "tool_call", "custom_tool_call"):
            cid = payload.get("call_id") or payload.get("id")
            ck = (session_file, cid) if cid else None
            if ck and ck in seen_calls:
                continue
            if ck:
                seen_calls.add(ck)
            tname = str(payload.get("name") or "unknown")
            targs = payload.get("arguments", payload.get("input"))
            tool_by_name[tname] += 1
            tool_by_cat[classify_tool(tname, targs)] += 1
            continue
        if parsed_usage:
            c, f, w, o, cost_info,identity = parsed_usage
            stop_reasons["token_count"] += 1
            reqs.append({
                "_event_id":identity,"t": t, "session": session_file, "model": model_key,
                "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w, "cost": cost_info,
            })

    return build_report(
        "codex", "OpenAI Codex CLI", str(root), len(files), scanned_bytes, timed_out,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        tool_by_name, tool_by_cat, stop_reasons, compactions, cfg,
    )


def analyze_claude(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Native Claude parser with streaming deduplication by message.id."""
    t0 = time.monotonic()
    root = roots[0]
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    tail_bytes = int(cfg["tail_mb"] * 1024 * 1024) if cfg["tail_mb"] > 0 else 0
    if "single_file" in cfg:
        files=[cfg["single_file"]]
    else:
        files = list_recent_files(root, cfg["max_files"], ".jsonl", predicate=lambda p: not is_bridge_workdir(p), spread=bool(cfg.get("sample_windows")))
        if can_batch(cfg,files):
            return batch_scan('claude',roots,files,cfg,t0)


    # Deduplicate by (session_file, message.id): Claude Code may stream multiple rows per message
    dedup_msgs: Dict[Tuple[str, str], Dict[str, Any]] = {}
    tool_events: List[Tuple[datetime, str, str, str, Any, Optional[str]]] = []
    compaction_events: List[datetime] = []
    last_ts = None
    scanned_bytes = 0
    timed_out = False
    excluded_bridge_rows = 0

    for path,lines,nbytes in scan_inputs(files,tail_bytes,cfg.get("label","Reading logs"),cfg):
        if time.monotonic() - t0 > cfg["timeout"]:
            timed_out = True
            break
        scanned_bytes += nbytes
        sf = f"{path.parent.name}/{path.name}"
        canonical = re.sub(r"^-var-home-","-home-",sf)
        for line_idx, raw in enumerate(lines):
            if not cfg.get("max_history") and len(raw) > 8_000_000:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            if is_bridge_workdir(d.get("cwd")):
                excluded_bridge_rows += 1
                continue
            t = parse_ts(d.get("timestamp"))
            if not t or t > now:
                continue
            dtype = d.get("type")
            if dtype in ("compaction", "compacted") or d.get("subtype") == "compact_boundary":
                compaction_events.append(t)
                continue
            if dtype != "assistant":
                continue
            m = d.get("message") if isinstance(d.get("message"), dict) else {}
            model = routed_model(str(m.get("model") or d.get("model") or "claude-unknown"),route_hint("anthropic",m,d))
            worker_model(model)
            if not match_model(model, cfg["model_filter"]):
                continue

            if last_ts is None or t > last_ts:
                last_ts = t

            for b in ([] if cfg.get("max_history") else m.get("content") or []):
                if isinstance(b, dict) and b.get("type") == "tool_use":
                    tool_events.append((t, sf, model, str(b.get("name") or "unknown"), b.get("input"), b.get("id")))

            u = m.get("usage")
            if not isinstance(u, dict):
                continue
            c = num(u, "cache_read_input_tokens", "cacheRead")
            f = num(u, "input_tokens", "input")
            w = num(u, "cache_creation_input_tokens", "cacheWrite")
            o = num(u, "output_tokens", "output")
            if (c + f + w + o) == 0:
                continue

            mid = str(m.get("id") or d.get("uuid") or f"line_{line_idx}")
            key = (sf, mid)
            sr = str(m.get("stop_reason") or "unknown")
            prev = dedup_msgs.get(key)
            # Keep the row with the most output tokens (final stream state)
            if prev is None or o >= prev["o"]:
                dedup_msgs[key] = {
                    "t": t, "session": canonical, "model": model,
                    "_event_id": ("claude",mid) if mid.startswith(("msg_","msg-")) or d.get("uuid")==mid else ("claude",path.name,mid),
                    "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w,
                    "cost": extract_cost(u), "sr": sr,
                }

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)

    reqs = []
    stop_reasons = Counter()
    for r in sorted(dedup_msgs.values(), key=lambda x: x["t"]):
        if end_t is None:
            break
        if start_t is not None and (r["t"] < start_t or r["t"] > end_t):
            continue
        stop_reasons[r["sr"]] += 1
        reqs.append(r)

    seen_calls = set()
    tool_by_name, tool_by_cat = Counter(), Counter()
    for t, sf, model, tname, targs, cid in tool_events:
        if end_t is None:
            break
        if start_t is not None and (t < start_t or t > end_t):
            continue
        ck = (sf, cid) if cid else None
        if ck and ck in seen_calls:
            continue
        if ck:
            seen_calls.add(ck)
        tool_by_name[tname] += 1
        tool_by_cat[classify_tool(tname, targs)] += 1

    compactions = sum(
        1 for ct in compaction_events
        if end_t is not None and (start_t is None or (start_t <= ct <= end_t))
    )

    report = build_report(
        "claude", "Claude Code (native)", str(root), len(files), scanned_bytes, timed_out,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        tool_by_name, tool_by_cat, stop_reasons, compactions, cfg,
    )
    report["scan"]["bridge_rows_excluded"] = excluded_bridge_rows
    return report


def extract_transcript_usage(event: dict) -> Optional[Tuple[int, int, int, int, Optional[dict]]]:
    """Only explicit token counters. Never infer context/cache from transcript text."""
    containers = [event] + [event[k] for k in ("message", "response", "metadata") if isinstance(event.get(k), dict)]
    for obj in containers:
        for key in ("usage", "token_usage", "tokenUsage", "usageMetadata", "usage_metadata"):
            u = obj.get(key)
            if not isinstance(u, dict):
                continue
            if any(k in u for k in ("promptTokenCount", "prompt_token_count", "candidatesTokenCount", "candidates_token_count")):
                inp = num(u, "promptTokenCount", "prompt_token_count")
                c = num(u, "cachedContentTokenCount", "cached_content_token_count")
                o = num(u, "candidatesTokenCount", "candidates_token_count") + num(u, "thoughtsTokenCount", "thoughts_token_count")
                f, w = max(0, inp - c), 0
            elif any(k in u for k in ("input_tokens", "prompt_tokens", "output_tokens", "completion_tokens", "input", "output")):
                inp = num(u, "input_tokens", "prompt_tokens", "input")
                c = num(u, "cached_input_tokens", "cache_read_input_tokens", "cacheRead")
                details = u.get("prompt_tokens_details") or u.get("input_tokens_details")
                if isinstance(details, dict):
                    c = max(c, num(details, "cached_tokens"))
                w = num(u, "cache_creation_input_tokens", "cacheWrite")
                o = num(u, "output_tokens", "completion_tokens", "output")
                separate_cache = "cache_read_input_tokens" in u or "cache_creation_input_tokens" in u or "cacheRead" in u or "cacheWrite" in u
                f = inp if separate_cache else max(0, inp - c)
            else:
                continue
            if c + f + w + o:
                return c, f, w, o, extract_cost(u)
    return None


def set_usage_coverage(report: dict, missing: int) -> None:
    measured = report["totals"]["requests"]
    report["usage_coverage"] = {
        "measured_requests": measured,
        "unmeasured_events": missing,
        "observed_events": measured + missing,
        "projection_eligible": measured > 0 and missing == 0 and not report.get("invalid_timestamps"),
    }


def projection_eligible(report: dict) -> bool:
    if report.get("invalid_timestamps") or report.get("scan",{}).get("read_errors"):
        return False
    return bool(report.get("usage_coverage", {}).get("projection_eligible", report["totals"]["requests"] > 0 and not report.get("tokens_estimated", False))) and not report.get("scan", {}).get("timed_out", False)


def analyze_agy(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Parser for Antigravity (agy CLI / app / IDE) under ~/.gemini/antigravity*/brain."""
    t0 = time.monotonic()
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    tail_bytes = int(cfg["tail_mb"] * 1024 * 1024) if cfg["tail_mb"] > 0 else 0

    root_label = ", ".join(str(r) for r in roots)
    if "single_file" in cfg:
        files=[cfg["single_file"]]
    else:
        all_files: List[Path] = []
        for r in roots:
            all_files.extend(list_recent_files(r, cfg["max_files"], ".jsonl", spread=bool(cfg.get("sample_windows"))))
        # Prefer transcript_full.jsonl when both transcript versions exist
        by_parent: Dict[Path, Path] = {}
        for f in all_files:
            if f.name not in ("transcript.jsonl", "transcript_full.jsonl"):
                continue
            cur = by_parent.get(f.parent)
            if cur is None or f.name == "transcript_full.jsonl":
                by_parent[f.parent] = f
        files = sorted(by_parent.values(), key=lambda p: p.stat().st_mtime, reverse=True)[:cfg["max_files"]]
        if can_batch(cfg,files):
            return batch_scan('agy',roots,files,cfg,t0)


    raw_events = []
    last_ts = None
    scanned_bytes = 0
    timed_out = False
    missing_usage = 0

    for path,lines,nbytes in scan_inputs(files,tail_bytes,cfg.get("label","Reading logs"),cfg):
        if time.monotonic() - t0 > cfg["timeout"]:
            timed_out = True
            break
        scanned_bytes += nbytes
        conv_name = str(path.parent.resolve())
        for raw in lines:
            if not cfg.get("max_history") and len(raw) > 8_000_000:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            t = parse_ts(d.get("created_at") or d.get("timestamp"))
            if not t or t > now:
                continue
            source = str(d.get("source") or "").upper()
            tools_list = d.get("tool_calls") if isinstance(d.get("tool_calls"), list) else []
            if source != "MODEL":
                continue

            model = routed_model(str(d.get("model") or d.get("model_name") or "agy-unknown"),route_hint("google",d))
            worker_model(model)
            if not match_model(model, cfg["model_filter"]):
                continue

            usage = extract_transcript_usage(d)
            if last_ts is None or t > last_ts:
                last_ts = t
            raw_events.append((t, conv_name, model, usage, [] if cfg.get("max_history") else tools_list, str(d.get("status") or "DONE")))

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)
    raw_events.sort(key=lambda x: x[0])

    reqs = []
    tool_by_name, tool_by_cat, stop_reasons = Counter(), Counter(), Counter()
    for t, sf, model, usage, tools_list, status in raw_events:
        if end_t is None:
            break
        if start_t is not None and (t < start_t or t > end_t):
            continue
        stop_reasons[status] += 1
        for tc in tools_list:
            if isinstance(tc, dict):
                tname = str(tc.get("name") or tc.get("tool") or "unknown")
                targs = tc.get("args", tc.get("arguments", tc.get("input")))
                tool_by_name[tname] += 1
                tool_by_cat[classify_tool(tname, targs)] += 1
        if usage is None:
            missing_usage += 1
            continue
        c, f, w, o, cost_info = usage
        reqs.append({
            "t": t, "session": sf, "model": model,
            "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w, "cost": cost_info,
        })

    report = build_report(
        "agy", "Antigravity (agy)", root_label, len(files), scanned_bytes, timed_out,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        tool_by_name, tool_by_cat, stop_reasons, 0, cfg,
    )
    set_usage_coverage(report, missing_usage)
    return report


def analyze_opencode(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Read-only parser for OpenCode SQLite (~/.local/share/opencode/opencode.db)."""
    t0 = time.monotonic()
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    db_path = next((p for p in roots if p.name == "opencode.db" and p.exists()), None)
    if db_path is None and roots and (roots[0] / "opencode.db").exists():
        db_path = roots[0] / "opencode.db"

    raw_rows = []
    last_ts = None
    scanned_bytes = 0
    files_checked = 0

    if db_path and db_path.exists():
        files_checked = 1
        scanned_bytes = db_path.stat().st_size
        if not _live:print(f"[opencode] db={db_path}", file=sys.stderr, flush=True)
        tmp_dir = None
        try:
            # Copy a temporary snapshot to avoid interfering with the active WAL
            tmp_dir = tempfile.mkdtemp(prefix="oc_audit_")
            tmp_db = Path(tmp_dir) / "opencode.db"
            shutil.copy2(db_path, tmp_db)
            for ext in ("-wal", "-shm"):
                side = Path(str(db_path) + ext)
                if side.exists():
                    shutil.copy2(side, Path(str(tmp_db) + ext))

            conn = sqlite3.connect(f"file:{tmp_db}?mode=ro", uri=True)
            cur = conn.cursor()
            tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
            msg_table = "message" if "message" in tables else ("session_message" if "session_message" in tables else None)
            if msg_table:
                cols = [r[1] for r in cur.execute(f"PRAGMA table_info({msg_table})").fetchall()]
                if "data" in cols:
                    sel_cols = ["data"]
                    if "session_id" in cols:
                        sel_cols.append("session_id")
                    if "time_created" in cols:
                        sel_cols.append("time_created")
                    elif "created_at" in cols:
                        sel_cols.append("created_at")
                    full=cfg.get("max_history")
                    count=cur.execute(f"SELECT count(*) FROM {msg_table}").fetchone()[0]
                    progress=Progress(cfg.get("label","OpenCode"),count if full else min(count,8000),"rows")
                    q = f"SELECT {', '.join(sel_cols)} FROM {msg_table} ORDER BY rowid DESC" + ("" if full else " LIMIT 8000")
                    for i,row in enumerate(cur.execute(q),1):
                        if i%100==0: progress.update(i)
                        try:
                            d = json.loads(row[0]) if isinstance(row[0], str) else {}
                        except Exception:
                            continue
                        if not isinstance(d, dict) or d.get("role") != "assistant":
                            continue
                        sf = str(row[1]) if len(row) > 1 and row[1] else str(d.get("sessionID") or "opencode")
                        t_raw = (d.get("time") or {}).get("completed") or (d.get("time") or {}).get("created") or (row[2] if len(row) > 2 else None)
                        t = parse_ts(t_raw)
                        if not t or t > now:
                            continue
                        provider = d.get("providerID") or d.get("provider") or ""
                        model = d.get("modelID") or d.get("model") or "unknown"
                        model_key = f"{provider}/{model}" if provider else str(model)
                        if not match_model(model_key, cfg["model_filter"]):
                            continue
                        tok = d.get("tokens") if isinstance(d.get("tokens"), dict) else {}
                        cache = tok.get("cache") if isinstance(tok.get("cache"), dict) else {}
                        f = num(tok, "input")
                        o = num(tok, "output") + num(tok, "reasoning")
                        c = num(cache, "read")
                        w = num(cache, "write")
                        if (c + f + w + o) == 0:
                            continue
                        cost_val = d.get("cost")
                        cost_info = {"total": float(cost_val), "input": 0.0, "output": 0.0, "cache_read": 0.0, "cache_write": 0.0} if isinstance(cost_val, (int, float)) and cost_val > 0 else None
                        if last_ts is None or t > last_ts:
                            last_ts = t
                        raw_rows.append({"t": t, "session": sf, "model": model_key, "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w, "cost": cost_info})
                    progress.update(progress.total,True)
            conn.close()
        except Exception as exc:
            cfg["read_errors"]=cfg.get("read_errors",0)+1
            if not _live:print(f"[opencode][warn] SQLite read failed: {exc}", file=sys.stderr, flush=True)
        finally:
            if tmp_dir:
                shutil.rmtree(tmp_dir, ignore_errors=True)

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)
    if "schedule_cache" in cfg:
        sessions = defaultdict(list)
        for row in raw_rows:
            sessions[row["session"]].append(row["t"])
        cfg["schedule_cache"]["opencode"] = local_schedule(sessions,now,not cfg.get("max_history"))
    raw_rows.sort(key=lambda x: x["t"])
    reqs = [r for r in raw_rows if end_t is not None and (start_t is None or (start_t <= r["t"] <= end_t))]

    return build_report(
        "opencode", "OpenCode", str(db_path or roots[0]), files_checked, scanned_bytes, False,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        Counter(), Counter(), Counter({"assistant": len(reqs)} if reqs else {}), 0, cfg,
    )


def analyze_cursor(roots: List[Path], cfg: Dict[str, Any]) -> Dict[str, Any]:
    """Parser for ~/.cursor/projects/**/agent-transcripts/**/*.jsonl."""
    t0 = time.monotonic()
    root = roots[0]
    now = cfg["now"]
    window = timedelta(minutes=cfg["minutes"])
    tail_bytes = int(cfg["tail_mb"] * 1024 * 1024) if cfg["tail_mb"] > 0 else 0
    if "single_file" in cfg:
        files=[cfg["single_file"]]
    else:
        files = [p for p in list_recent_files(root, cfg["max_files"] * 2, ".jsonl", spread=bool(cfg.get("sample_windows"))) if "agent-transcripts" in str(p)][:cfg["max_files"]]
        if can_batch(cfg,files):
            return batch_scan('cursor',roots,files,cfg,t0)


    raw_events = []
    last_ts = None
    scanned_bytes = 0
    timed_out = False
    missing_events = []

    for path,lines,nbytes in scan_inputs(files,tail_bytes,cfg.get("label","Reading logs"),cfg):
        if time.monotonic() - t0 > cfg["timeout"]:
            timed_out = True
            break
        scanned_bytes += nbytes
        for raw in lines:
            if not cfg.get("max_history") and len(raw) > 8_000_000:
                continue
            try:
                d = json.loads(raw)
            except Exception:
                continue
            if not isinstance(d, dict):
                continue
            t = parse_ts(d.get("timestamp") or d.get("createdAt"))
            if not t or t > now:
                continue
            role = d.get("role") or (d.get("message") or {}).get("role")
            if role != "assistant":
                continue
            model = str(d.get("model") or "cursor-agent")
            worker_model(model)
            if not match_model(model, cfg["model_filter"]):
                continue
            usage = extract_transcript_usage(d)
            if last_ts is None or t > last_ts:
                last_ts = t
            if usage is None:
                missing_events.append(t)
                continue
            c, f, w, o, cost_info = usage
            raw_events.append({"t": t, "session": path.name, "model": model, "c": c, "f": f, "w": w, "o": o, "ctx": c + f + w, "cost": cost_info})

    end_t = now if cfg["anchor"] == "now" else last_ts
    start_t = None if (cfg["all"] or end_t is None) else (end_t - window)
    raw_events.sort(key=lambda x: x["t"])
    reqs = [r for r in raw_events if end_t is not None and (start_t is None or (start_t <= r["t"] <= end_t))]

    report = build_report(
        "cursor", "Cursor Agent", str(root), len(files), scanned_bytes, timed_out,
        time.monotonic() - t0, last_ts, start_t, end_t, reqs,
        Counter(), Counter(), Counter({"assistant": len(reqs)} if reqs else {}), 0, cfg,
    )
    missing = sum(1 for t in missing_events if end_t is not None and t <= end_t and (start_t is None or t >= start_t))
    set_usage_coverage(report, missing)
    return report


ANALYZERS = {
    "pi": analyze_pi,
    "pi-claude": analyze_pi_claude,
    "codex": analyze_codex,
    "claude": analyze_claude,
    "agy": analyze_agy,
    "opencode": analyze_opencode,
    "cursor": analyze_cursor,
}


# =============================================================================
# MONTHLY PROJECTIONS (ALSO SAVED IN JSON)
# =============================================================================

def migration_profiles(reports):
    result={}
    for harness,key in [("pi","pi_deepseek"),("claude","target_sample")]:
        result[harness]={"reference":MIGRATION_REFERENCE[key],"personalized":None,
                         "elapsed":MIGRATION_REFERENCE["pi_elapsed" if harness=="pi" else key]}
        candidates=[]
        for aid,r in reports.items():
            a=projection_usage(r) or r.get("active_usage") or {}
            keys=list(r.get("by_model",{}))
            if r.get("harness_id",r.get("agent"))!=harness or len(keys)!=1 or not projection_eligible(r):
                continue
            model=keys[0].lower()
            if not re.search(r"(?:^|/)deepseek[-_.]v4[.-]1[-_.]flash[-:@_.]1214(?:-cloud)?$",model):
                continue
            if harness=="pi" and (re.search("claude-bridge|claude-code/",model) or
                    not (re.search(r"(^|/)ollama(?:-cloud)?/",model) or model.endswith("-cloud"))):
                continue
            if a.get("minutes",0)>=30 and a["requests"]>=100 and a["output"]>0 and a["fresh_input"]+a["cached_input"]+a["cache_write"]>0:
                candidates.append({**{k:v for k,v in a.items() if k not in ("minute_bins","session_spans")},"source":aid,"model":model})
        if candidates:
            result[harness]["personalized"]=max(candidates,key=lambda x:x["minutes"])
    return result


def source_pace(r):
    a=r.get("active_usage") or {}
    return a["requests"]/a["minutes"] if a.get("minutes") and a["requests"] else None


def peak_load(reports,rpms):
    groups=defaultdict(list)
    for k in rpms:
        groups[reports[k].get("harness_id",k)].append(k)
    slots=0
    pace=0
    for keys in groups.values():
        rows=reports[keys[0]].get("activity_mix",{}).get("intervals",[])
        sets=[[k for k in keys if reports[k].get("activity_model") in row["models"]] for row in rows]
        if any(sum(row["seconds"] for row,g in zip(rows,sets) if k in g)<30 for k in keys):
            sets=[[k] for k in keys]
        slots+=max(map(len,sets))
        pace+=max(sum(rpms[k] for k in g) for g in sets)
    return slots,pace


def compute_projections(
    agents_reports: Dict[str, Dict[str, Any]],
    hours_per_day: float = 4.0,
    days_per_month: float = 22.0,
    offpeak_share: Optional[float] = None, target_harness="pi", profiles=None, scenario="auto",
) -> Dict[str, Any]:
    base_hours, base_days = hours_per_day, days_per_month

    profiles=profiles or migration_profiles(agents_reports)
    profile=profiles[target_harness]
    valid={k:r for k,r in agents_reports.items() if projection_eligible(r)}
    monthly=all(r.get("last_30_days") is not None for r in valid.values())
    manual_off=offpeak_share
    offpeak_share=offpeak_share or 0
    can_scale=bool(valid) and (monthly or all(source_pace(r) for r in valid.values()))
    if scenario=="auto":
        scenario="personalized" if target_harness!="pi" and profile["personalized"] else "calibrated" if can_scale else "reference"
    if scenario in ("personalized","pooled"):
        sample=profile["personalized"]
    elif scenario=="reference":
        sample=profile.get("elapsed",profile["reference"])
    else:
        sample=profile["reference"]
    rpms={}
    def simulate_for(rates: Dict[str, float], hourly_current_usd: float, mean_out: float, p95_ctx: float, hours_per_day, days_per_month, slots, peak_rpm, observed=None) -> Dict[str, Any]:
        monthly_minutes = hours_per_day * days_per_month * 60.0
        # Monthly tokens in millions
        f_m = ((rates["fresh_per_min"] + rates["cache_write_per_min"]) * monthly_minutes) / 1e6
        c_m = (rates["cached_per_min"] * monthly_minutes) / 1e6
        o_m = (rates["output_per_min"] * monthly_minutes) / 1e6
        if observed is not None:
            f_m,c_m,o_m=[observed[k]/1e6 for k in ("fresh","cached","output")]
        total_input_m = f_m + c_m
        current_monthly = hourly_current_usd * hours_per_day * days_per_month if hourly_current_usd is not None else None

        # 1. Ollama Cloud
        ol_cat = CLOUD_PROVIDERS_CATALOG[0]
        ol_peak = f_m * ol_cat["peak_in"] + c_m * ol_cat["peak_cache"] + o_m * ol_cat["peak_out"]
        ol_off = f_m * ol_cat["offpeak_in"] + c_m * ol_cat["offpeak_cache"] + o_m * ol_cat["offpeak_out"]
        ol_raw = (1.0 - offpeak_share) * ol_peak + offpeak_share * ol_off

        if observed is not None:
            ol_raw=observed["usage_usd"]
        rows = []
        for pl in ol_cat["plans"]:
            actual = pl["monthly_fee"] + max(0.0, ol_raw - pl["included_credits"])
            rows.append({
                "provider": "Ollama Cloud",
                "constrained": slots > (10 if pl["id"] in ("ollama_max","ollama_team") else 3),
                "plan": pl["label"],
                "monthly_usd": round(actual, 2),
                "monthly_fee_usd": pl["monthly_fee"],
                "included_credits_usd": pl["included_credits"],
                "optional_extra_usage_usd": round(max(0, ol_raw - pl["included_credits"]), 2),
                "included_workload_fraction": min(1, pl["included_credits"] / ol_raw) if ol_raw else 1,
                "raw_usage_usd": round(ol_raw, 2),
                "notes": pl["notes"],
            })

        # 2. Fireworks AI
        fw_cat = CLOUD_PROVIDERS_CATALOG[1]
        for tr in fw_cat["tiers"]:
            actual = f_m * tr["in"] + c_m * tr["cache"] + o_m * tr["out"]
            rows.append({
                "provider": "Fireworks AI",
                "plan": tr["label"],
                "monthly_usd": round(actual, 2),
                "raw_usage_usd": round(actual, 2),
                "notes": tr["notes"],
                "constrained": tr["id"] in ("fw_spot","fw_flex_spot"),
            })

        # 3. OpenRouter
        or_cat = CLOUD_PROVIDERS_CATALOG[2]
        for tr in or_cat["tiers"]:
            raw = f_m * tr["in"] + c_m * tr["cache"] + o_m * tr["out"]
            actual = raw * or_cat["fee_mult"]
            rows.append({
                "provider": "OpenRouter",
                "plan": tr["label"],
                "monthly_usd": round(actual, 2),
                "raw_usage_usd": round(raw, 2),
                "notes": tr["notes"],
            })

        # 4. OpenCode
        oc_cat = CLOUD_PROVIDERS_CATALOG[3]
        oc_peak = f_m * oc_cat["go_peak_in"] + c_m * oc_cat["go_peak_cache"] + o_m * oc_cat["go_peak_out"]
        oc_off = f_m * oc_cat["go_offpeak_in"] + c_m * oc_cat["go_offpeak_cache"] + o_m * oc_cat["go_offpeak_out"]
        oc_go_raw = (1.0 - offpeak_share) * oc_peak + offpeak_share * oc_off
        if observed is not None: oc_go_raw=observed["usage_usd"]
        go_hour=peak_rpm*60/sample["requests"]/1e6*((sample["fresh_input"]+sample["cache_write"])*oc_cat["go_peak_in"]+sample["cached_input"]*oc_cat["go_peak_cache"]+sample["output"]*oc_cat["go_peak_out"])
        burn_5h=observed["go_5h"] if observed is not None else min(oc_go_raw,5*go_hour)
        burn_week=observed["go_week"] if observed is not None else oc_go_raw/4.33
        for pl in oc_cat["plans"]:
            cap_5h = pl["allowance"] * pl["cap_5h_pct"]
            over_allowance = max(0.0, oc_go_raw - pl["allowance"])
            cap_week = pl["allowance"] * pl["cap_week_pct"]
            constrained = burn_5h > cap_5h or burn_week > cap_week or over_allowance > 0
            split=observed["go_splits"][pl["id"]] if observed is not None else None
            extra=split["api"]*oc_cat["console"]["fee_mult"] if split else (None if constrained else 0)
            if split: constrained=extra>1e-8
            warn = f"Warning: estimated 5h burst ${burn_5h:.1f} > cap ${cap_5h:.0f}" if burn_5h > cap_5h else f"Within 5h cap (${burn_5h:.1f} / ${cap_5h:.0f})"
            rows.append({
                "provider": "OpenCode",
                "plan": pl["label"],
                "monthly_usd": None if extra is None else round(pl["monthly_fee"]+extra, 2),
                "monthly_fee_usd": pl["monthly_fee"],
                "included_credits_usd": pl["allowance"],
                "included_workload_fraction": min(1,(split["covered"] if split else pl["allowance"])/oc_go_raw) if oc_go_raw else 1,
                "optional_extra_usage_usd": None if extra is None else round(extra,2),
                "raw_usage_usd": round(oc_go_raw, 2),
                "notes": f"{pl['notes']} — {warn}",
                "constrained": constrained,
            })
        con = oc_cat["console"]
        con_raw = f_m * con["in"] + c_m * con["cache"] + o_m * con["out"]
        rows.append({
            "provider": "OpenCode",
            "plan": con["label"],
            "monthly_usd": round(con_raw * con["fee_mult"], 2),
            "raw_usage_usd": round(con_raw, 2),
            "notes": con["notes"],
        })

        rows.sort(key=lambda x: x["monthly_usd"] if x["monthly_usd"] is not None else float("inf"))
        cheapest_cloud = next((row for row in rows if not row.get("constrained")), None)

        local_rows = []
        for lp in LOCAL_PROFILES:
            amort_m = (lp["hw_cost_usd"] / lp["amort_months"]) + lp["monthly_power_usd"]
            gen_s = (mean_out / lp["tok_per_sec"]) if mean_out > 0 else 0.0
            breakeven_m = None
            if cheapest_cloud and cheapest_cloud["monthly_usd"] > lp["monthly_power_usd"]:
                net_save = cheapest_cloud["monthly_usd"] - lp["monthly_power_usd"]
                breakeven_m = round(lp["hw_cost_usd"] / net_save, 1) if net_save > 0 else None
            local_rows.append({
                "id": lp["id"],
                "name": lp["name"],
                "monthly_tco_usd": round(amort_m, 2),
                "hw_cost_usd": lp["hw_cost_usd"],
                "monthly_power_usd": lp["monthly_power_usd"],
                "tok_per_sec": lp["tok_per_sec"],
                "est_response_gen_s": round(gen_s, 1),
                "fits_p95_ctx": p95_ctx <= lp["max_comfortable_ctx"],
                "breakeven_vs_cheapest_cloud_months": breakeven_m,
            })

        return {
            "assumptions": {
                "hours_per_day": hours_per_day,
                "days_per_month": days_per_month,
                "offpeak_share": offpeak_share,
                "migration_profile":scenario,"target_harness":target_harness,
                "volume_source":sample,"peak_slots":slots,"peak_requests_per_minute":peak_rpm,
                "pace_basis":{"pooled":"source calls with target input","personalized":"source calls with measured context","calibrated":"source active minutes","reference":"elapsed reference minutes only"}[scenario],
                "source_token_rates_replaced":True,"go_peak_hour_usd":go_hour,
                "target_cache_share": c_m/total_input_m if total_input_m else 0,
                "reference_request_pace_factor": 1.0,
            },
            "monthly_tokens_millions": {
                "fresh_plus_write": round(f_m, 3),
                "cached": round(c_m, 3),
                "output": round(o_m, 3),
            },
            "current_equiv_monthly_usd": round(current_monthly, 2) if current_monthly is not None else None,
            "cheapest_cloud": cheapest_cloud,
            "savings_vs_current_pct": None,
            "cloud_options": rows,
            "local_options": local_rows,
        }

    if monthly:
        per_agent={}
        excluded=[k for k in agents_reports if k not in valid]
        entries={}
        for aid,rep in valid.items():
            a=projection_usage(rep)
            if not a["requests"]:
                excluded.append(aid)
                continue
            sched=rep.get("schedule",{})
            estimate=sched.get("estimate",{})
            scale=1.
            for field in ("hours","days"):
                if sched.get("override_"+field) and estimate.get(field):
                    scale*=sched[field]/estimate[field]
            if scale>0:
                entries[aid]=(a,scale)
        def run(items):
            usage=replay(items,sample,scenario,manual_off)
            h=usage["hours"] or 1
            unpriced=any(a["priced_requests"]<a["requests"] for a,_ in items)
            p95=max((((r.get("per_request") or {}).get("context_tokens") or {}).get("p95") or 0 for r in valid.values()),default=0)
            out=simulate_for(dict(fresh_per_min=0,cache_write_per_min=0,cached_per_min=0,output_per_min=0),
                   None if unpriced else usage["api"]/h,sample["output"]/sample["requests"],p95,h,1,usage["slots"],0,usage)
            out["assumptions"].update(hours_per_day=None,days_per_month=None,allocated_hours=usage["hours"],
                monthly_requests=usage["calls"],offpeak_share=usage["off_calls"]/usage["calls"] if usage["calls"] else 0,
                observed_calls=sum(a["requests"] for a,_ in items),peak_requests_per_minute=None,go_peak_hour_usd=None,
                pace_basis="elapsed example" if scenario=="reference" else "one target call per selected source event, last 30 calendar days",
                volume_basis="source input by minute" if scenario in ("calibrated","personalized") else "target mean input per call",
                pricing_basis="UTC timestamps" if manual_off is None else "manual",replay=usage)
            if not unpriced:
                out["current_equiv_monthly_usd"]=round(usage["api"],6)
            out["known_api_value_monthly_usd"]=round(usage["api"],2) if any(a["priced_requests"] for a,_ in items) else None
            return out
        for key,item in entries.items():
            per_agent[key]=run([item])
        combined=run(list(entries.values()))
        combined["unpriced_workloads"]=[k for k,(a,factor) in entries.items() if a["priced_requests"]<a["requests"]]
    else:
        # Calculate combined parallel and individual harness projections
        combined_rates = {"fresh_per_min": 0.0, "cache_write_per_min": 0.0, "cached_per_min": 0.0, "output_per_min": 0.0}
        shares = schedule_shares(agents_reports)
        combined_hourly_usd = 0.0
        known_hourly_usd = 0.0
        priced_workloads = 0
        unpriced_workloads = []
        max_p95_ctx = 0.0
        out_means = []

        per_agent = {}
        excluded = []
        for aid, rep in agents_reports.items():
            if not projection_eligible(rep):
                excluded.append(aid)
                continue
            sched = rep.get("schedule", {})
            h,d = sched.get("hours", base_hours),sched.get("days", base_days)
            share = shares[aid]
            rpm=source_pace(rep) if scenario=="calibrated" else sample["requests"]/sample["minutes"]
            rpms[aid]=rpm
            ar = {k:sample[name]*share*rpm/sample["requests"] for k,name in
                  [("fresh_per_min","fresh_input"),("cached_per_min","cached_input"),
                   ("cache_write_per_min","cache_write"),("output_per_min","output")]}
            hourly = (rep["equiv_costs"] or {}).get("extrapolated_per_hour_usd")
            known_hourly = (rep.get("pricing_coverage") or {}).get("known_api_value_per_hour_usd",hourly)
            if known_hourly is not None:
                known_hourly_usd += known_hourly*h*d*share
                priced_workloads += 1
            if hourly is None:
                unpriced_workloads.append(aid)
            hourly = hourly * share if hourly is not None else None
            mean_out = sample["output"]/sample["requests"]
            p95_ctx = ((rep["per_request"]["context_tokens"] or {}).get("p95")) or 0.0
            per_agent[aid] = simulate_for(ar, hourly, mean_out, p95_ctx,h,d,1,rpm)

            per_agent[aid]["assumptions"].update(time_share=share, allocated_hours=h*d*share,source_active_rpm=source_pace(rep),target_rpm=rpm,monthly_requests=rpm*60*h*d*share)
            for k in combined_rates:
                combined_rates[k] += ar[k]*h*d
            combined_hourly_usd = combined_hourly_usd + hourly*h*d if combined_hourly_usd is not None and hourly is not None else None
            max_p95_ctx = max(max_p95_ctx, p95_ctx)
            if mean_out > 0:
                out_means.append((mean_out, rep["totals"]["requests"]))

        span = max((x["assumptions"]["hours_per_day"]*x["assumptions"]["days_per_month"] for x in per_agent.values()),default=0) or 1
        combined = simulate_for(
            {k:v/span for k,v in combined_rates.items()},
            combined_hourly_usd/span if combined_hourly_usd is not None else None,
            (sum(v*n for v,n in out_means) / sum(n for _,n in out_means)) if out_means else 0.0,
            max_p95_ctx,span,1,*peak_load(valid,rpms),
        )
        combined["assumptions"].update(hours_per_day=None,days_per_month=None,
            model_schedule="Per harness, log-based model shares when available",
            allocated_hours=sum(x["assumptions"]["allocated_hours"] for x in per_agent.values()))
        combined["known_api_value_monthly_usd"] = round(known_hourly_usd,2) if priced_workloads else None
        combined["unpriced_workloads"] = unpriced_workloads
    fees={}
    incomplete=False
    for r in valid.values():
        for b in r.get("billing") or [{}]:
            if b.get("mode") in ("api","extra_usage"):
                continue
            if b.get("mode")=="subscription" and b.get("group") and b.get("monthly_fee_usd") is not None:
                fees[b["group"]]=b["monthly_fee_usd"]
            else:
                incomplete=True
    combined["subscription_list_usd"]=sum(fees.values()) if fees or (valid and not incomplete) else None
    combined["unverified_plans"]=incomplete
    combined["subscription_groups_usd"]=fees
    combined["assumptions"]["monthly_requests"]=sum(v["assumptions"]["monthly_requests"] for v in per_agent.values())
    if not per_agent or not combined["assumptions"]["allocated_hours"]:
        combined.update({"cheapest_cloud": None, "savings_vs_current_pct": None, "current_equiv_monthly_usd": None, "cloud_options": [], "local_options": []})
    return {"combined": combined, "per_agent": per_agent, "excluded_agents": excluded}


# =============================================================================
# INTERACTIVE INTERFACE (CURSES + FALLBACK)
# =============================================================================

def curses_checklist(agents: List[Dict[str, Any]]) -> List[str]:
    selected = [bool(ag["detected"]) for ag in agents]

    def _run(stdscr):
        curses.curs_set(0)
        # curses handles keys and terminal restoration. Draw via the same
        # text stream as the dashboard, even on narrow ncurses builds.
        idx = 0
        while True:
            h,w=stdscr.getmaxyx()
            stdscr.refresh()
            frame=["\033[H"]
            def put(y,text,key="text",focus=False):
                if 0<=y<h-1 and w>=5:
                    clipped=fit(text,w-3)[0]
                    line=color(key,clipped,focus or y==0,sys.stdout)
                    if focus:
                        line="\033[7m"+line+"\033[0m"
                    frame.append(f"\033[{y+1};1H\033[2K "+line)
            put(0,"  GO OPEN WEIGHTS   /   SELECT HARNESSES","codex")
            put(1,"  j/k Move   Space Toggle   A All   Enter Scan   Q Quit","muted")
            visible=max(1,h-6)
            first=max(0,idx-visible+1)
            for i in range(first,min(len(agents),first+visible)):
                ag=agents[i]
                key=ag["id"]
                mark=glyph("◉","[x]") if selected[i] else glyph("○","[ ]")
                meta=f'{ag["file_count"]} files   {ag["age"]}' if ag["detected"] else "not detected"
                name=ag["name"] if w>=40 else key
                pointer=glyph("›",">") if i==idx else " "
                line=f" {pointer} {mark}  {icon(key):2} {name:<24} {meta}"
                put(3+i-first,line.ljust(min(w-3,74)),key if ag["detected"] else "muted",i==idx)
            put(min(h-2,4+len(agents)),f"  {sum(selected)} selected   /   {len(agents)} available","codex")
            frame.append("\033[J")
            sys.stdout.write("".join(frame))
            sys.stdout.flush()

            ch = stdscr.getch()
            if ch in (curses.KEY_UP, ord("k")):
                idx = (idx - 1) % len(agents)
            elif ch in (curses.KEY_DOWN, ord("j")):
                idx = (idx + 1) % len(agents)
            elif ch == ord(" "):
                selected[idx] = not selected[idx]
            elif ch in (ord("a"), ord("A")):
                target = not all(selected[i] for i, ag in enumerate(agents) if ag["detected"])
                for i, ag in enumerate(agents):
                    if ag["detected"] or not target:
                        selected[i] = target
            elif ch in (10, 13, curses.KEY_ENTER):
                if any(selected):
                    return [agents[i]["id"] for i in range(len(agents)) if selected[i]]
            elif ch in (ord("q"), ord("Q"), 27):
                return []

    return curses.wrapper(_run)


def fallback_checklist(agents: List[Dict[str, Any]]) -> List[str]:
    print("\n=== GO OPEN WEIGHTS / Detected agents ===")
    default_idxs = []
    for i, ag in enumerate(agents, 1):
        status = f"DETECTED ({ag['file_count']} files, last: {ag['age']})" if ag["detected"] else "not detected"
        print(f"  {i}. {ag['name']:<22} [{status}]")
        if ag["detected"]:
            default_idxs.append(str(i))
    default_str = ",".join(default_idxs) or "1"
    raw = input(f"\nWhich agents? (comma-separated numbers, e.g. 1,2) [{default_str}]: ").strip()
    raw = raw or default_str
    chosen = []
    for tok in raw.split(","):
        tok = tok.strip()
        if tok.isdigit():
            n = int(tok)
            if 1 <= n <= len(agents):
                chosen.append(agents[n - 1]["id"])
    return chosen


def run_interactive_wizard(agents: List[Dict[str, Any]], args: argparse.Namespace) -> Tuple[List[str], float, bool, str, str, Path]:
    if sys.stdin.isatty() and terminal(sys.stdout):
        try:
            chosen_ids = curses_checklist(agents)
        except Exception:
            chosen_ids = fallback_checklist(agents)
    else:
        chosen_ids = [ag["id"] for ag in agents if ag["detected"]]

    if not chosen_ids:
        print("No agents selected. Exiting.", file=sys.stderr)
        sys.exit(0)

    print("\n"+color("codex","  GO OPEN WEIGHTS  /  CONFIGURE",True,sys.stdout))
    print("  "+"   ".join(color(key,icon(key)+" "+key,True,sys.stdout) for key in chosen_ids))

    def prompt(title,help_text):
        return color("agy","  "+glyph("›",">")+" ",True,sys.stdout)+color("text",title,True,sys.stdout)+"  "+color("muted",help_text,stream=sys.stdout)+"  "
    minutes = args.minutes
    use_all = args.all
    while not use_all:
        raw = input(prompt("History",f"[{minutes}]  all history or minutes (5, 30, 60)")).strip().lower()
        if not raw:
            break
        if raw=="all":
            use_all=True
            break
        try:
            minutes = parse_duration(raw)
            break
        except argparse.ArgumentTypeError:
            print("Enter max or a positive number of minutes.")
    anchor = args.anchor
    if not use_all and minutes!="max":
        raw_anchor = input(f"Time window anchor [{anchor}] (latest or now): ").strip().lower()
        anchor = raw_anchor if raw_anchor in ("latest","now") else anchor

    # Optional model filter
    raw_model = input(prompt("Model filter","[all]")).strip()
    model_filter = raw_model.lower()

    # 3) Report output directory
    default_out = str(args.out)
    raw_out = input(prompt("Save report to",f"[{default_out}]")).strip()
    out_dir = Path(os.path.expanduser(raw_out or default_out)).resolve()

    print(color("line",glyph("─","-") * 55,stream=sys.stdout))
    return chosen_ids, minutes, use_all, anchor, model_filter, out_dir


# =============================================================================
# GO OPEN WEIGHTS / LOCAL REPORT TRANSFER
# =============================================================================

DISCLAIMER = (
    "I checked benchmarks, pricing and how each agent logs usage, but I may "
    "have misread an event or made a mistake in the math. Prices and limits "
    "can also change. Please check the numbers against your own logs and "
    "provider dashboard before changing plans."
)

VERSION = "1.0.4"
VIEWER = "https://goopenweights.bromb.in"


def open_viewer(report, origin=VIEWER, timeout=120):
    """Serve one JSON response to the selected viewer on loopback only."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import secrets
    import webbrowser
    from urllib.parse import urlsplit

    origin = origin.rstrip("/")
    parts = urlsplit(origin)
    if origin != VIEWER and not (parts.scheme == "http" and parts.hostname == "127.0.0.1"
                                 and parts.port and origin == f"http://127.0.0.1:{parts.port}"):
        raise ValueError("Use the official viewer or a local http://127.0.0.1:PORT viewer.")
    payload = json.dumps(report, ensure_ascii=False, separators=(",", ":")).encode()
    ticket = secrets.token_hex(32)
    sent = threading.Event()
    lock = threading.Lock()

    class Transfer(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def setup(self):
            super().setup()
            self.connection.settimeout(8)

        def allowed(self):
            if (self.headers.get("Host") != f"127.0.0.1:{self.server.server_port}"
                or self.headers.get("Origin") != origin or sent.is_set()
                or not secrets.compare_digest(self.path.encode(), ("/"+ticket).encode())):
                self.send_error(403)
                return False
            return True

        def headers_for_viewer(self):
            self.send_header("Access-Control-Allow-Origin", origin)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Vary", "Origin")

        def do_OPTIONS(self):
            if not self.allowed():
                return
            self.send_response(204)
            self.headers_for_viewer()
            self.send_header("Access-Control-Allow-Methods", "GET")
            self.send_header("Access-Control-Allow-Private-Network", "true")
            self.end_headers()

        def do_GET(self):
            with lock:
                if not self.allowed():
                    return
                self.send_response(200)
                self.headers_for_viewer()
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)
                self.wfile.flush()
                sent.set()

    with ThreadingHTTPServer(("127.0.0.1", 0), Transfer) as server:
        server.timeout = .2
        link = f"{origin}/?import#local={server.server_port}.{ticket}"
        print(f"  Opening {origin} · waiting up to {timeout}s for the browser. Ctrl+C stops sharing.")
        if not webbrowser.open_new_tab(link):
            return False
        end = time.monotonic() + timeout
        while not sent.is_set() and time.monotonic() < end:
            server.handle_request()
        return sent.is_set()


# =============================================================================
# MAIN
# =============================================================================

def read_object(path):
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
        return value if isinstance(value, dict) else {}
    except (OSError, ValueError):
        return {}


def jwt_metadata(token):
    # Decode local claims only. Never print/export credentials or account IDs.
    import base64
    try:
        part = token.split(".")[1]
        data = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        claims = data.get("https://api.openai.com/auth", {}) if isinstance(data, dict) else {}
        return claims if isinstance(claims, dict) else {}
    except (AttributeError, IndexError, ValueError, TypeError):
        return {}


def select_native(reports):
    """Prefer native subscription candidates and keep other routes opt-in."""
    candidates = defaultdict(list)
    for key,report in reports.items():
        report["default_selected"]=False
        aid=report.get("harness_id",key)
        if aid not in ("codex","claude","agy") or not projection_eligible(report):
            continue
        def matches(model):
            prefix,_,name=model.lower().rpartition("/")
            if any(k in model.lower() for k in ("ollama","openrouter","deepseek","proxy","local","bedrock","vertex")):
                return False
            if aid=="claude":
                return prefix in ("","anthropic") and bool(re.match(r"^(?:claude-)?(?:opus|haiku|sonnet|fable)(?:-|$)",name))
            if aid=="codex":
                return prefix in ("","openai","openai-codex") and bool(re.match(r"^(?:gpt-\d|o[134](?:-|$)|codex-)",name))
            return prefix in ("","google","google-gemini","models") and name.startswith("gemini-")
        models=list(report.get("by_model",{}))
        if not models or not all(matches(m) for m in models):
            continue
        if any(b.get("mode") in ("api","extra_usage") or "Custom endpoint" in b.get("label","") for b in report.get("billing",[])):
            continue
        candidates[aid].append(report)
    for group in candidates.values():
        recent=[r for r in group if not r.get("historical_model")]
        for report in recent:
            report["default_selected"]=True


def mac_claude_status(root):
    """Ask the installed CLI for status, retaining only an allowlisted plan hint."""
    import subprocess
    binary=shutil.which("claude")
    if not binary:
        return {}
    try:
        proc=subprocess.run([binary,"auth","status"],cwd=Path.home(),timeout=6,
            stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,
            env={**os.environ,"DISABLE_TELEMETRY":"1"})
        if proc.returncode:
            return {}
        info=json.loads(proc.stdout)
        if not isinstance(info,dict) or info.get("loggedIn") is not True or info.get("authMethod")!="claude.ai":
            return {}
        if info.get("configDirectory") and Path(info["configDirectory"]).expanduser().resolve()!=root.resolve():
            return {}
        return {k:info[k] for k in ("subscriptionType","rateLimitTier") if isinstance(info.get(k),str)}
    except (OSError,ValueError,TypeError,subprocess.TimeoutExpired):
        return {}


def detect_billing(reports, discovered):
    roots = {a["id"]: a["roots"][0].parent for a in discovered}
    pi = read_object(roots["pi"] / "auth.json")
    cd = read_object(roots["codex"] / "auth.json")
    cr = read_object(roots["claude"] / ".credentials.json")
    settings = read_object(roots["claude"] / "settings.json").get("env", {})
    settings = settings if isinstance(settings, dict) else {}
    oauth = cr.get("claudeAiOauth") or {}
    oauth = oauth if isinstance(oauth, dict) else {}
    auth_source="Claude local OAuth metadata"
    root=roots["claude"]
    current_config=Path(os.environ.get("CLAUDE_CONFIG_DIR",str(Path.home()/".claude"))).expanduser()
    mac=sys.platform=="darwin" and root.resolve()==current_config.resolve()
    desktop=mac and any(p.exists() for p in (Path.home()/"Library/Application Support/Claude",
        Path("/Applications/Claude.app"),Path.home()/"Applications/Claude.app"))
    if mac and not oauth and any(a.get("harness_id",a.get("agent")) in ("claude","pi-claude") for a in reports.values()):
        oauth=mac_claude_status(root)
        auth_source="Claude CLI status (current account only)"
    groups = {}
    openai_plans = {"plus": ("ChatGPT Plus", 20), "prolite": ("ChatGPT Pro 100", 100), "pro": ("ChatGPT Pro 200", 200), "promax": ("ChatGPT Pro 500", 500), "free": ("ChatGPT Free", 0)}
    claude_plans = {"pro": ("Claude Pro", 20), "max": ("Claude Max (tier unknown)", None), "max5x": ("Claude Max 5x", 100), "max20x": ("Claude Ultra / Max 20x", 200), "ultra": ("Claude Ultra", 200)}
    def result(mode, label, fee=None, identity=None, source="Local configuration"):
        group = None
        if identity:
            group = groups.setdefault(identity, "account-" + str(len(groups)+1))
        return {"mode": mode, "label": label, "monthly_fee_usd": fee, "group": group, "source": source, "invoice_verified": False}
    def openai(token, account, source):
        data = jwt_metadata(token)
        tier = str(data.get("chatgpt_plan_type") or "").lower()
        label, fee = openai_plans.get(tier, ("ChatGPT subscription (tier unavailable)", None))
        identity = data.get("chatgpt_account_id") or account
        return result("subscription", label, fee, ("openai", str(identity)) if identity else None, source)
    def endpoint_provider():
        from urllib.parse import urlparse
        base = os.environ.get("ANTHROPIC_BASE_URL") or settings.get("ANTHROPIC_BASE_URL") or ""
        try:
            host = (urlparse(base).hostname or "").lower()
        except ValueError:
            host = ""
        for domain, label in [("ollama.com","Ollama Cloud"), ("openrouter.ai","OpenRouter"), ("deepseek.com","DeepSeek API"), ("opencode.ai","OpenCode"), ("fireworks.ai","Fireworks AI")]:
            if host == domain or host.endswith("." + domain):
                return label
        if host in ("localhost","127.0.0.1","::1"):
            return "Local endpoint"
        return None

    def claude(first_party=True):
        base = settings.get("ANTHROPIC_BASE_URL") or os.environ.get("ANTHROPIC_BASE_URL", "")
        if any(settings.get(k) or os.environ.get(k) for k in ("ANTHROPIC_AUTH_TOKEN","CLAUDE_CODE_USE_BEDROCK","CLAUDE_CODE_USE_VERTEX","CLAUDE_CODE_USE_FOUNDRY")):
            return result("unknown","Custom endpoint (billing not verified)")
        if base and not re.fullmatch(r"https://api[.]anthropic[.]com/?",str(base),re.I):
            return result("unknown", "Custom endpoint (billing not verified)")
        if settings.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_API_KEY"):
            return result("api", "Anthropic API key")
        if oauth:
            tier = str(oauth.get("rateLimitTier") or "").lower().replace("_","").replace("-","")
            plan = re.sub(r"[-_ ]","",str(oauth.get("subscriptionType") or "").lower())
            plan = "max20x" if "max20x" in tier else "max5x" if "max5x" in tier else plan
            label, fee = claude_plans.get(plan, ("Claude subscription (tier unavailable)", None))
            if desktop and first_party:
                hint=result("unknown","Claude Desktop account not confirmed",source="Desktop installed; CLI account may differ")
                if plan in claude_plans:
                    hint["cli_plan_hint"]=label
                return hint
            return result("subscription", label, fee, ("claude", str(roots["claude"])), auth_source)
        if desktop and first_party:
            return result("unknown","Claude Desktop account not confirmed",source="Desktop installed; plan unavailable")
        return result("unknown", "Claude Code authentication not verified")
    for aid, report in reports.items():
        aid = report.get("harness_id", aid)
        bindings = []
        for model in report.get("by_model", {}):
            provider = model.split("/")[0].lower() if "/" in model else ""
            ref = model_reference(model)
            if aid in ("codex","agy","claude") and provider in ("api","external","ollama"):
                b=result("api" if provider=="api" else "unknown",{"api":"API usage","ollama":"Ollama route","external":"Third-party route"}[provider],source="Session metadata")
            elif aid == "pi-claude":
                b = claude(False)
                if b["mode"] == "unknown" and b["label"] == "Claude Code authentication not verified":
                    b = result("subscription", "Claude Bridge · Claude Code route (plan unverified)", source="Harness identity")
            elif aid == "pi":
                entry = pi.get(provider) or {}
                entry = entry if isinstance(entry, dict) else {}
                kind = str(entry.get("type") or "").lower()
                if provider == "openai-codex":
                    b = openai(entry.get("access"), entry.get("accountId"), "Pi Codex OAuth metadata / provider")
                elif provider == "anthropic" and kind == "oauth":
                    b = result("extra_usage", "Anthropic third-party OAuth · extra usage", source="Pi local OAuth metadata")
                elif kind == "api_key":
                    b = result("api", provider + " API key", source="Pi local authentication")
                elif provider == "opencode-go":
                    b = result("subscription", "OpenCode Go (tier unavailable)", source="Provider route")
                else:
                    b = result("unknown", provider + " billing not verified" if provider else "Billing route unavailable")
            elif aid == "codex" and ref and ref["provider"] == "OpenAI":
                tokens = cd.get("tokens") or {}
                tokens = tokens if isinstance(tokens, dict) else {}
                if cd.get("auth_mode") == "apikey" or cd.get("OPENAI_API_KEY"):
                    b = result("api", "OpenAI API key")
                elif tokens or str(cd.get("auth_mode","")).startswith("chatgpt"):
                    b = openai(tokens.get("id_token") or tokens.get("access_token"), tokens.get("account_id"), "Codex local OAuth metadata")
                else:
                    b = result("unknown", "Codex authentication not verified")
            elif aid == "claude" and provider in ("","anthropic") and (
                (ref and ref["provider"] == "Anthropic") or
                re.match(r"^(?:claude-)?(?:opus|haiku|sonnet|fable)(?:-|$)",model.lower().rsplit("/",1)[-1])):
                b = claude()
            elif aid == "claude":
                route = endpoint_provider()
                b = result("unknown", f"{route} via Claude Code (current endpoint; plan unverified)" if route else "Third-party model via Claude Code (billing not verified)", source="Current endpoint configuration" if route else "Model identity")
            elif provider == "opencode-go":
                b = result("subscription", "OpenCode Go (tier unavailable)", source="Provider route")
            else:
                b = result("unknown", "Billing route unavailable")
            b["model"] = model
            if report.get("historical_model"):
                b["source"] += " (historical billing not verified)"
            bindings.append(b)
        report["billing"] = bindings


def confirm_claude_plan(reports, interactive):
    pending = []
    for key, r in reports.items():
        if r.get("harness_id", key) != "claude" or r.get("historical_model"):
            continue
        for b in r.get("billing", []):
            if b.get("cli_plan_hint") == "Claude Max (tier unknown)" or b.get("label") == "Claude Max (tier unknown)":
                b.update(mode="subscription", label="Claude Max (tier unknown)",
                         source="CLI reports Max. Desktop account and tier unconfirmed.",
                         plan_family="max", tier_confirmed=False)
                pending.append(b)
    if not pending:
        return
    print("  Claude Max detected in the CLI. Check which plan covers your Claude Code sessions.", file=sys.stderr)
    if not interactive:
        return
    try:
        answer = input("  [1] Max 5x ($100)  [2] Ultra / Max 20x ($200)  [Enter] Decide in Overview: ").strip()
    except EOFError:
        return
    options = {"1": ("Claude Max 5x", 100), "2": ("Claude Ultra / Max 20x", 200)}
    if answer in options:
        label, fee = options[answer]
        for b in pending:
            b.update(label=label, monthly_fee_usd=fee, group=b.get("group") or "confirmed-claude",
                     source="User confirmed the plan in the scanner", tier_confirmed=True)


def parse_duration(raw):
    if str(raw).strip().lower()=="max":
        return "max"
    try:
        n = float(raw)
        if math.isfinite(n) and 0<n<=1e9:
            return n
    except ValueError:
        pass
    raise argparse.ArgumentTypeError("Use max or a positive number of minutes.")


def main() -> None:
    p = argparse.ArgumentParser(
        description="Go Open Weights · Analyze coding agent usage and estimate migration costs."
    )
    p.add_argument("--version", action="version", version="Go Open Weights v"+VERSION)
    p.add_argument("--no-open", action="store_true", help="Save JSON without opening the viewer or starting the local transfer.")
    p.add_argument("--include-cache-anomalies",action="store_true",help="Include repeated cache rewrites in forecasts (always visible in usage)")
    p.add_argument("--target-harness",choices=["pi","claude"],default="pi",help="Destination harness for the initial projection")
    p.add_argument("--jobs",type=int,default=5,help="Concurrent file workers per harness (default 5). Use 1 for sequential scanning.")
    p.add_argument("--no-interactive", action="store_true", help="Skip the setup wizard. The disclaimer still requires y on stdin.")
    p.add_argument("--agents", default="", help="Comma-separated agent IDs (e.g.: pi,pi-claude,codex,claude,agy,opencode).")
    p.add_argument("--minutes", type=parse_duration, default="max", help="All scanned activity per model (max, default) or a duration in minutes.")
    p.add_argument("--samples", type=int, choices=(1,2,3,4,5), default=3, help="Number of separated historical windows per model (default: 3).")
    p.add_argument("--hours-per-day", type=float, default=None, help="Override detected hours/day for every harness. Fallback: 4.")
    p.add_argument("--days-per-month", type=int, default=None, help="Override detected days/month for every harness. Fallback: 22.")
    p.add_argument("--all", action="store_true", help="Ignore --minutes and analyze the entire scanned tail.")
    p.add_argument("--anchor", choices=("latest", "now"), default="latest", help="Window anchor: latest or now.")
    p.add_argument("--model", default="", help="Model substring filter (default: '' = all).")
    p.add_argument("--out", type=Path, default=Path("./go-open-weights-report"), help="Output directory for report.json.")
    p.add_argument("--max-files", type=int, help="Optional file limit per harness (max: unlimited, numeric windows: 30).")
    p.add_argument("--tail-mb", type=float, help="Optional MiB per file (max: entire file, numeric windows: 12).")
    p.add_argument("--timeout", type=float, help="Optional deadline per harness. Uses one reader per harness when specified.")
    p.add_argument("--home", type=Path, default=Path.home())
    p.add_argument("--pi-dir", type=Path, default=None)
    p.add_argument("--codex-dir", type=Path, default=None)
    p.add_argument("--claude-dir", type=Path, default=None)
    p.add_argument("--agy-dir", type=Path, default=None)
    p.add_argument("--opencode-dir", type=Path, default=None)
    global ASCII
    p.add_argument("--ascii",action="store_true",help="Use ASCII symbols in the terminal, keeping colors.")
    args = p.parse_args()
    ASCII = ASCII or args.ascii
    if ASCII:
        for stream in (sys.stdout,sys.stderr):
            if hasattr(stream,"reconfigure"):
                stream.reconfigure(errors="replace")
    if args.samples<1:
        p.error("Use at least one sample.")
    if args.jobs<1:
        p.error("--jobs must be positive")

    overrides = {
        "pi": args.pi_dir,
        "codex": args.codex_dir,
        "claude": args.claude_dir,
        "agy": args.agy_dir,
        "opencode": args.opencode_dir,
    }
    if args.max_files is not None and args.max_files<1 or args.timeout is not None and (not math.isfinite(args.timeout) or args.timeout<=0) or args.tail_mb is not None and (not math.isfinite(args.tail_mb) or args.tail_mb<0):
        p.error("Invalid scan limits.")
    import textwrap
    print(f"Go Open Weights v{VERSION}",file=sys.stderr)
    if not args.no_open:
        print(f"After scanning, {VIEWER} can read this report once from your computer for 120 seconds. Use --no-open for JSON only.",file=sys.stderr)
    print(textwrap.fill(DISCLAIMER,width=76),file=sys.stderr)
    try:
        print("Do you understand and want to run the scan? [y/N] ",end="",file=sys.stderr,flush=True)
        accepted=input().strip().lower() in ("y","yes")
    except (EOFError,KeyboardInterrupt):
        accepted=False
    if not accepted:
        print("Scan cancelled.",file=sys.stderr)
        raise SystemExit(1)
    discovered = discover_agents(args.home, overrides, args.max_files or sys.maxsize, args.tail_mb or 0)
    by_id = {ag["id"]: ag for ag in discovered}

    if args.no_interactive or args.agents:
        if args.agents:
            chosen_ids = [x.strip().lower() for x in args.agents.split(",") if x.strip().lower() in by_id]
        else:
            chosen_ids = [ag["id"] for ag in discovered if ag["detected"]]
        minutes = args.minutes
        use_all = args.all
        anchor = args.anchor
        model_filter = args.model.strip().lower()
        out_dir = args.out.resolve()
    else:
        chosen_ids, minutes, use_all, anchor, model_filter, out_dir = run_interactive_wizard(discovered, args)

    if not chosen_ids:
        print("No agents detected or selected. Exiting.", file=sys.stderr)
        sys.exit(1)

    hours = args.hours_per_day if args.hours_per_day is not None else 4.0
    days = args.days_per_month if args.days_per_month is not None else 22
    max_history = minutes=="max" and not use_all
    unlimited=max_history or use_all
    max_files=args.max_files or (sys.maxsize if unlimited else 30)
    tail_mb=args.tail_mb if args.tail_mb is not None else (0 if unlimited else 12)
    timeout=args.timeout if args.timeout is not None else math.inf
    if minutes=="max":
        minutes=1.0  # No fixed window is used in history mode.
        anchor="latest"
    if not (math.isfinite(hours) and 0 <= hours <= 24 and 0 <= days <= 31 and math.isfinite(minutes) and minutes > 0):
        p.error("Invalid schedule or sample duration.")
    distributed = not use_all and anchor == "latest"
    now = datetime.now(timezone.utc)
    cfg = {
        "now": now,
        "minutes": minutes,
        "all": use_all or distributed,
        "max_history": max_history,
        "sample_windows": args.samples if distributed else 0,
        "anchor": anchor,
        "model_filter": model_filter,
        "max_files": max_files,
        "tail_mb": tail_mb,
        "timeout": timeout,
    }

    agents_reports: Dict[str, Dict[str, Any]] = {}
    cfg["jobs"]=args.jobs
    chosen_ids=list(dict.fromkeys(chosen_ids))
    # A clock-relative window and explicit deadlines require a shared scan boundary.
    concurrent = args.jobs>1
    file_jobs=args.jobs if cfg["all"] and math.isinf(timeout) else 1
    print(color("codex",f"  SCAN  /  {len(chosen_ids)} harnesses  /  {file_jobs} file workers per harness",True),file=sys.stderr)
    with ThreadPoolExecutor(max_workers=len(chosen_ids) if concurrent else 1) as coordinators, ScanView([by_id[a] for a in chosen_ids]) as view:
        futures={aid:coordinators.submit(run_scan,by_id[aid],cfg) for aid in chosen_ids}
        if _live:
            while True:
                view.paint()
                if not wait(futures.values(),timeout=.09).not_done:
                    break
            view.paint()
        results={aid:job.result() for aid,job in futures.items()}
    for aid in chosen_ids:
        ag = by_id[aid]
        if aid in results:
            parent,estimate=results[aid]
            valid = estimate["days"] > 0
            schedule = dict(estimate=estimate,
                hours=hours if args.hours_per_day is not None or not valid else estimate["hours"],
                days=days if args.days_per_month is not None or not valid else estimate["days"],
                override_hours=args.hours_per_day is not None,override_days=args.days_per_month is not None)
            mark=color(aid,icon(aid)+" "+ag["name"],True,sys.stdout)
            print(f"  {mark}  {schedule['hours']:g} h/day {glyph('×','x')} {schedule['days']} days/month"
                  + (" (CLI override)" if schedule["override_hours"] or schedule["override_days"] else "")
                  + (" (no recent activity, fallback)" if not valid else " (partial logs)" if estimate["partial"] else " (estimated)"))
            parent["schedule"]=schedule
            model_reports = parent.pop("_sampled_reports", None)
            if model_reports:
                missing = parent.get("usage_coverage", {}).get("unmeasured_events", 0)
                for i, sub in enumerate(model_reports):
                    sub["schedule"]=schedule
                    if "bridge_rows_excluded" in parent.get("scan",{}):
                        sub["scan"]["bridge_rows_excluded"] = parent["scan"]["bridge_rows_excluded"]
                    if missing:
                        # Missing telemetry anywhere in the scanned history cannot
                        # be assigned reliably to a model sample.
                        set_usage_coverage(sub, missing)
                        sub["sample_notes"] += " Unattributed missing usage in scanned history; excluded from projections."
                    agents_reports[aid if len(model_reports)==1 else f"{aid}:{i+1}"] = sub
            else:
                agents_reports[aid] = parent

    detect_billing(agents_reports, discovered)
    confirm_claude_plan(agents_reports, not args.no_interactive and sys.stdin.isatty())
    if any(not a.get("historical_model") and b["label"] in ("Claude Desktop account not confirmed","Claude Code authentication not verified","Claude Max (tier unknown)") for a in agents_reports.values() for b in a["billing"]):
        print("  Claude plan not confirmed. Choose your plan in Overview if you use a subscription.",file=sys.stderr)
    select_native(agents_reports)
    for key,a in agents_reports.items():
        a["skip_cache_anomalies"]=not args.include_cache_anomalies
        alert=(a.get("last_30_days") or {}).get("cache_anomaly")
        if alert:
            action="included in" if args.include_cache_anomalies else "excluded from"
            print(f"[!] {key} {a.get('activity_model','')} | repeated cache writes | {alert['requests']:,} calls {action} forecasts",file=sys.stderr)
    baseline = {k:v for k,v in agents_reports.items() if v.get("default_selected", not all("deepseek-v4.1-flash" in m.lower() for m in v.get("by_model",{})))}
    profiles=migration_profiles(agents_reports)
    projections = compute_projections(baseline, hours, days,target_harness=args.target_harness,profiles=profiles)
    projections["scenarios"]={}
    for scenario in ("personalized","calibrated","pooled","reference"):
        if (scenario in ("personalized","pooled") and not profiles[args.target_harness]["personalized"]) or (scenario=="calibrated" and not all(source_pace(v) for v in baseline.values())):
            continue
        projections["scenarios"][scenario]=compute_projections(baseline,hours,days,None,args.target_harness,profiles,scenario)["combined"]

    report = {
        "tool_version": VERSION, "schema_version": 1,
        "generated_at_utc": now.isoformat(),
        "config": {
            "skip_cache_anomalies":not args.include_cache_anomalies,
            "cache_filter":"Per session and model, 20 consecutive calls, at least 16 write-majority calls, at least 1M cache writes and 80% of input written. Only write-majority calls are flagged.",
            "count_window_start":month_start(now).isoformat(),"count_window_end":now.isoformat(),
            "time_policy":"30 local calendar dates including today. UTC minute bins [epoch minute, calls, input]. Peak Mon-Fri 12:00 to 18:00 UTC, end exclusive.",
            "selected_agents": chosen_ids,"target_harness":args.target_harness,
            "window_label": "max_history" if max_history else "all_scanned" if use_all else f"{args.samples}x{minutes:g}m_per_model" if distributed else f"last_{minutes:g}m",
            "sample_windows": args.samples if distributed and not max_history else 0,
            "max_files":None if max_files==sys.maxsize else max_files, "tail_mb":tail_mb,"timeout":timeout if math.isfinite(timeout) else None,
            "hours_per_day": hours,
            "days_per_month": days,
            "minutes": "max" if max_history else minutes,
            "all": use_all,
            "anchor": anchor,
            "model_filter": model_filter or None,
        },
        "target_model": TARGET_MODEL_INFO,
        "migration_reference": MIGRATION_REFERENCE,
        "cloud_catalog": CLOUD_PROVIDERS_CATALOG,
        "local_profiles": LOCAL_PROFILES,
        "projections_default": projections,"migration_profiles":profiles,
        "agents": agents_reports,
    }

    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "report.json"


    json_path.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


    # Compact terminal summary
    comb = projections["combined"]
    best = comb.get("cheapest_cloud")
    print("\n"+color("codex",glyph("✓","OK")+"  GO OPEN WEIGHTS / SCAN COMPLETE",True,sys.stdout))
    for aid, rep in agents_reports.items():
        family=model_family(next(iter(rep.get("by_model",{})),"")) or rep.get("harness_id",aid.split(":")[0])
        title=color(family,icon(family)+" "+rep["agent_name"],True,sys.stdout)
        model_name=safe_label(next(iter(rep.get("by_model",{})),""))
        if model_name:title+=" "+color(family,model_name,stream=sys.stdout)
        if not projection_eligible(rep):
            coverage = rep.get("usage_coverage", {})
            print(f"  {title} | missing or incomplete telemetry | events without usage={coverage.get('unmeasured_events', 'n/a')}")
            continue
        eq_h = (rep["equiv_costs"] or {}).get("extrapolated_per_hour_usd")
        eq_display = f"${eq_h:.2f}/h" if eq_h is not None else "n/a"
        ctx_m = (rep["per_request"]["context_tokens"] or {}).get("mean") or 0
        print(
            f"  {title} | 30d={(rep.get('last_30_days') or {}).get('requests',0):,} | scanned req={rep['totals']['requests']:<4} | "
            f"tok={rep['totals']['total_tokens']:>10,} | ctx_avg={int(ctx_m):>7,} | eq{glyph('≈','~')}{eq_display}"
        )
    seen_anomalies=set()
    for r in agents_reports.values():
        for model,count in r.get("timestamp_exclusions",{}).items():
            key=(r["agent"],model)
            if key not in seen_anomalies:
                print(f"  Timestamp anomaly: {key[0]} / {model}, {count} requests removed before aggregation.")
                seen_anomalies.add(key)
    for harness in chosen_ids:
        rec=next((r for r in agents_reports.values() if r["agent"]==harness),{})
        count=sum(rec.get("deduplicated_messages",{}).values())+rec.get("scan",{}).get("codex_repeated_counts",0)
        if count:
            print(f"  {harness}: {count:,} repeated usage records excluded across the scan")
    if projections["excluded_agents"]:
        print("Excluded from projections: " + ", ".join(projections["excluded_agents"]))
    sample=profiles[args.target_harness]["personalized"]
    if sample and sample.get("ollama_repriced_usd") is not None:
        print(f"  Observed target sample {sample['source']}: {sample['requests']:,} calls | ${sample['ollama_repriced_usd']:.2f} repriced at Ollama rates (not an invoice)")
    if best:
        assumptions=comb["assumptions"]
        src=assumptions["volume_source"]
        if src.get("source")=="builtin-pi-1214-4283":
            hit=src["cached_input"]/(src["cached_input"]+src["fresh_input"]+src["cache_write"])
            print(f"  Built-in Pi + DeepSeek 1214 | {src['requests']:,} calls | {hit:.4%} cached | {src['output']/src['requests']:.2f} output tokens/call")
        maxplan=next(row for row in comb["cloud_options"] if row["provider"]=="Ollama Cloud" and "Max" in row["plan"])
        print(f"  Last 30 dates: {assumptions['monthly_requests']:,.0f} modeled calls | {assumptions['offpeak_share']:.1%} off-peak | {assumptions['peak_slots']} peak session slots")
        print(f"  Ollama Max: ${maxplan['raw_usage_usd']:.2f} usage / ${maxplan['included_credits_usd']:.0f} included | ${maxplan['monthly_usd']:.2f} with extras"+(" | queue risk" if maxplan["constrained"] else ""))
        fee=comb["subscription_list_usd"]
        label=f"${fee:.2f}/m" if fee is not None else "unverified"
        if comb["unverified_plans"] and fee is not None: label+=" + unverified"
        print(
            f"\n{args.target_harness} / {comb['assumptions']['migration_profile']} / timestamp rates. Current subscription list: {label} "
            f"{glyph('→','->')} lowest modeled full-coverage cloud cost (including extra usage) for DeepSeek V4.1 Flash 1214: {best['plan'].replace(chr(8212),'-') if ASCII else best['plan']} (${best['monthly_usd']:.2f}/m)"
        )
    print(color("codex","\n  REPORT",True,sys.stdout))
    print(f"  JSON : {json_path.resolve()}")
    if not args.no_open:
        try:
            if open_viewer(report):
                print("  Report delivered to the viewer.")
                return
        except (KeyboardInterrupt, OSError) as exc:
            print(f"  Automatic transfer stopped. {exc}", file=sys.stderr)
        print(f"  Open {VIEWER}/?import and choose {json_path} manually.")


if __name__ == "__main__":
    main()
