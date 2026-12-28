
# 準確度檢討（W15）

## 準確度

- **F1 分數**：目前已完成規準與 Prompt 設計（v1），**待實際輸入 CIS「缺陷辨識評分」軌道執行 AI 品質驗證工程師後回填實測 TP / FP / FN 與 F1 分數**（不可預先捏造實測分數）。
- **計算公式說明**：
  - `Precision = TP / (TP + FP)`
  - `Recall = TP / (TP + FN)`
  - `F1 = 2 × (Precision × Recall) / (Precision + Recall)`

## 修正歷程與盲點

- **漏抓的問題（False Negative）**：
  - 初期草稿若僅寫「檢查資料洩漏」，AI 容易只抓出字面上有 `LEAK_` 的欄位（如 `LEAK_FUTURE_DEFAULT`），而漏抓名字看起來很正常的當期催收紀錄（`collection_flag`）或隱藏在文字報告中的靜默刪列行為（Silent Drop）。
- **AI 品質驗證工程師抓錯或抓太多（False Positive／誤判了什麼）**：
  - AI 可能會因為看到文件中有提到 `AGE`、`MARITAL_STATUS` 或 `collection_flag`（例如在「已剔除清單」或「討論紀錄」中提及），就誤判專案違規而給出錯誤退件。
- **針對它我修正了什麼**：
  1. 在 `grading_prompt.md` 的「檢查什麼」與「什麼情況算有問題」中，明確列舉風險類型與具體判定條件（區分「放進訓練特徵 `X`」與「僅出現在排除說明/稽核紀錄」）。
  2. 要求 AI 在回報格式中必須附上 `location` 與 `evidence`，避免只靠關鍵字掃描就草率判定。
- **為什麼那樣改**：
  - 透過明確的判定邊界與證據要求，能同時降低「漏抓隱性洩漏（提高 Recall）」以及「誤抓排除紀錄中的敏感字詞（提高 Precision）」，進而提升整體 F1 分數與審查可信度。
