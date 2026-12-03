# CIS W12｜模組 I：資料工程（ETL）— 信用卡違約預測資料清洗

本專案完成消金部門「信用違約預測專案」之原始資料健檢、業務語意確認、資料清洗腳本開發與 QA 驗證。

## 專案檔案結構
* `credit-dirty.csv`：原始輸入資料（219 列 × 8 欄）
* `clean_credit_data.py`：資料清洗與自我 QA 驗證腳本（規則版本 `v1.0`，`SEED = 42`）
* `credit-clean.csv`：清洗後輸出資料（159 列 × 8 欄）
* `credit-quarantine.csv`：隔離／排除資料與原因紀錄（60 列）
* `transformation_summary.json`：轉換筆數與檔案 SHA-256 摘要
* `decision_log.md`：逐欄檢查與清洗決策紀錄
* `transformation_report.md`：轉換摘要與重現說明
* `qa_defect_report.md`：QA 驗收回應與殘餘風險

## 重現執行方式
```bash
pip install pandas numpy
python clean_credit_data.py
