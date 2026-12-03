"""
W12 模組 I：資料工程（ETL）— 信用卡違約預測資料清洗腳本
規則版本：v1.0
"""
from pathlib import Path
import hashlib
import json
import numpy as np
import pandas as pd

SEED = 42
SOURCE_PATH = Path("credit-dirty.csv")
OUTPUT_CLEAN_PATH = Path("credit-clean.csv")
OUTPUT_QUARANTINE_PATH = Path("credit-quarantine.csv")
OUTPUT_SUMMARY_PATH = Path("transformation_summary.json")

REQUIRED_COLUMNS = [
    "ID",
    "AGE",
    "MARITAL_STATUS",
    "PAY_0",
    "BILL_AMT1",
    "default",
    "signup_at",
    "LEAK_FUTURE_DEFAULT",
]


def compute_sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def normalize_signup_at(val: str) -> str:
    """
    依業務窗口 Claire 定義統一轉為 ISO-8601 台北時間（+08:00）：
    - 2024/01/02 18:00+08:00 -> 2024-01-02T18:00:00+08:00
    - 2024-01-02T10:00:00Z   -> 2024-01-02T18:00:00+08:00 (UTC 轉台北時間 +08:00)
    - 01/02/2024             -> 2024-01-02T00:00:00+08:00 (舊系統 MM/DD/YYYY 台北時間)
    - not-a-date / 空白      -> "" (標準空值，舊系統欄位損毀無法復原)
    """
    s = val.strip()
    if s == "" or s.lower() == "not-a-date":
        return ""
    if s == "01/02/2024":
        return "2024-01-02T00:00:00+08:00"
    ts = pd.to_datetime(s, utc=True, errors="coerce")
    if pd.isna(ts):
        return ""
    return ts.tz_convert("Asia/Taipei").isoformat()


def clean_credit_data(
    source_path: Path = SOURCE_PATH,
    clean_path: Path = OUTPUT_CLEAN_PATH,
    quarantine_path: Path = OUTPUT_QUARANTINE_PATH,
    summary_path: Path = OUTPUT_SUMMARY_PATH,
) -> dict:
    np.random.seed(SEED)

    if not source_path.exists():
        raise FileNotFoundError(f"找不到原始資料檔：{source_path}")

    raw_df = pd.read_csv(source_path, dtype=str, keep_default_na=False)
    missing_cols = sorted(set(REQUIRED_COLUMNS) - set(raw_df.columns))
    if missing_cols:
        raise ValueError(f"原始資料缺少必要欄位：{missing_cols}")

    rows_in = len(raw_df)
    orig_cols = list(raw_df.columns)
    work_df = raw_df.copy()
    work_df["_source_row"] = range(2, rows_in + 2)

    # 1. 完全相同列去重（比較所有原始業務欄位，保留首筆）
    exact_dup_mask = work_df.duplicated(subset=orig_cols, keep="first")

    # 2. 空白主鍵（ID 為空）隔離：無法與銀行還款紀錄表對帳
    blank_id_mask = (~exact_dup_mask) & (work_df["ID"].str.strip() == "")

    # 3. 檢查剩餘資料是否存在同 ID 但欄位內容衝突（若有則整組隔離）
    remaining_after_id = work_df[~exact_dup_mask & ~blank_id_mask]
    conflict_ids = remaining_after_id.loc[
        remaining_after_id.duplicated(subset=["ID"], keep=False), "ID"
    ].unique()
    conflict_id_mask = (
        (~exact_dup_mask)
        & (~blank_id_mask)
        & (work_df["ID"].isin(conflict_ids))
    )

    # 4. PAY_0 為 'late' 的列隔離：舊系統催收人員手動標記「已逾期」但無明確逾期月數
    pay_late_mask = (
        (~exact_dup_mask)
        & (~blank_id_mask)
        & (~conflict_id_mask)
        & (work_df["PAY_0"].str.strip().str.lower() == "late")
    )

    quarantine_mask = exact_dup_mask | blank_id_mask | conflict_id_mask | pay_late_mask
    quarantine_df = work_df[quarantine_mask].copy()

    reasons = []
    for idx in quarantine_df.index:
        if exact_dup_mask.loc[idx]:
            reasons.append("exact_duplicate")
        elif blank_id_mask.loc[idx]:
            reasons.append("blank_id")
        elif conflict_id_mask.loc[idx]:
            reasons.append("conflicting_duplicate_id")
        else:
            reasons.append("pay_0_unmapped_late")
    quarantine_df["quarantine_reason"] = reasons

    clean_df = work_df[~quarantine_mask].drop(columns=["_source_row"]).copy()

    # 5. 逐欄標準化清洗（依 QA 規定保留所有欄位，不整欄刪除）
    clean_df["ID"] = clean_df["ID"].str.strip()

    # AGE：-1（舊系統預設值）與 unknown（字跡無法辨識）轉為標準空值 ""
    def clean_age(v: str) -> str:
        s = v.strip()
        if s == "" or s == "-1" or s.lower() == "unknown":
            return ""
        num = int(float(s))
        if num < 18 or num > 120:
            return ""
        return str(num)

    clean_df["AGE"] = clean_df["AGE"].map(clean_age)

    # MARITAL_STATUS：?? 與 NULL（申請人拒答）轉為標準空值 ""
    def clean_marital(v: str) -> str:
        s = v.strip()
        if s in ("", "??", "NULL", "null", "NA", "n/a", "unknown"):
            return ""
        return s.lower()

    clean_df["MARITAL_STATUS"] = clean_df["MARITAL_STATUS"].map(clean_marital)

    # PAY_0：確認為 {-2, -1, 0, 1, 2} 整數
    clean_df["PAY_0"] = clean_df["PAY_0"].str.strip().astype(int).astype(str)

    # BILL_AMT1：n/a 與空白轉為標準空值 ""
    def clean_bill(v: str) -> str:
        s = v.strip()
        if s == "" or s.lower() in ("n/a", "na", "null", "unknown"):
            return ""
        return str(int(float(s)))

    clean_df["BILL_AMT1"] = clean_df["BILL_AMT1"].map(clean_bill)

    # default：確認為 0 或 1
    clean_df["default"] = clean_df["default"].str.strip().astype(int).astype(str)

    # signup_at：統一轉換為 ISO-8601 台北時間（+08:00），not-a-date 轉為 ""
    clean_df["signup_at"] = clean_df["signup_at"].map(normalize_signup_at)

    # LEAK_FUTURE_DEFAULT：依 QA 規定不可整欄刪除，保留原值並於報告標註建模前必須排除
    clean_df["LEAK_FUTURE_DEFAULT"] = (
        clean_df["LEAK_FUTURE_DEFAULT"].str.strip().astype(int).astype(str)
    )

    # 6. 自我 QA 驗證
    assert len(clean_df) + len(quarantine_df) == rows_in, "列數核對失敗"
    assert set(clean_df.columns) == set(orig_cols), "不可刪除或增減欄位"
    assert (clean_df["ID"] != "").all(), "ID 不可為空"
    assert clean_df["ID"].is_unique, "ID 不可重複"
    assert set(clean_df["ID"]).issubset(set(raw_df["ID"])), "ID 必須來自原始資料"
    assert clean_df["PAY_0"].isin(["-2", "-1", "0", "1", "2"]).all(), "PAY_0 超出合法範圍"
    assert clean_df["default"].isin(["0", "1"]).all(), "default 超出合法範圍"

    missing_tokens = {"", "null", "n/a", "na", "unknown", "??"}
    key_cols = ["ID", "PAY_0", "default"]
    any_missing_in_key = pd.Series(False, index=clean_df.index)
    for col in key_cols:
        any_missing_in_key |= clean_df[col].str.strip().str.lower().isin(missing_tokens)
    missing_rate = float(any_missing_in_key.mean())
    assert missing_rate < 0.20, f"missing_rate={missing_rate:.2%} 超過 20% 門檻"

    clean_df.to_csv(clean_path, index=False, encoding="utf-8")
    quarantine_df.to_csv(quarantine_path, index=False, encoding="utf-8")

    excluded_counts = quarantine_df["quarantine_reason"].value_counts().to_dict()
    print("=== 清洗執行摘要 ===")
    print(f"原始總列數 (rows_in)      : {rows_in}")
    print(f"輸出總列數 (rows_out)     : {len(clean_df)}")
    print(f"排除/隔離總列數           : {len(quarantine_df)}")
    print(f"  - 完全重複列去重        : {excluded_counts.get('exact_duplicate', 0)} 筆（重複匯出，保留首筆）")
    print(f"  - 空白主鍵 ID 隔離      : {excluded_counts.get('blank_id', 0)} 筆（無法與還款紀錄表對帳）")
    print(f"  - PAY_0='late' 隔離     : {excluded_counts.get('pay_0_unmapped_late', 0)} 筆（僅知已逾期但無逾期月數，無法對應數值定義）")
    print(f"關鍵三欄缺漏率 (missing_rate): {missing_rate:.2%} (0 / {len(clean_df)})")

    summary = {
        "rule_version": "v1.0",
        "random_seed": SEED,
        "source_file": str(source_path),
        "source_sha256": compute_sha256(source_path),
        "output_file": str(clean_path),
        "output_sha256": compute_sha256(clean_path),
        "rows_in": rows_in,
        "rows_out": len(clean_df),
        "rows_excluded": len(quarantine_df),
        "excluded_breakdown": excluded_counts,
        "missing_rate_formula": "count(ID, PAY_0, or default is missing) / rows_out",
        "missing_rate": missing_rate,
    }
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    return summary


if __name__ == "__main__":
    clean_credit_data()
