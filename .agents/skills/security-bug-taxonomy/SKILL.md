---
name: security-bug-taxonomy
description: "Bản đồ phân loại lỗ hổng bảo mật theo 11 nhóm bề mặt tấn công (memory safety, injection, web platform, authn, authz/isolation, SSRF, business logic & race, crypto, cấu hình & supply chain, AI/LLM, mobile) — ánh xạ CWE ID + OWASP Top 10 (Web 2021 / API 2023 / LLM 2025), kèm MONEY MAP đối chiếu hạng mục thưởng thật (5.2b: vùng tiền vs vùng 0 đồng) và trục PHÁT HIỆN (tầng A-D) và trục CHỨNG MINH (P0-P3 + severity). Dùng khi pentest, code review bảo mật, phân loại finding, soạn báo cáo bug bounty, hay thiết kế test bảo mật."
version: 1.1.0
tags: [security, bug-taxonomy, cwe, owasp, pentest, bug-bounty, money-map]
---

# SKILL: Security Bug Taxonomy — Bản đồ lỗ hổng bảo mật (sát bảng thưởng)

> Mục đích: gắn nhãn mỗi finding bảo mật theo **NHÓM** lỗ hổng (mục 1) → lọc qua **BỘ LỌC TIỀN** (mục 6 bước 0) → chọn cách **PHÁT HIỆN** (mục 4) → **CHỨNG MINH + severity + bậc tiền** (mục 5) → ghi nhãn CWE để truy vết pattern lặp và phòng ngừa.
>
> Nguyên lý số 1 của skill này: **đừng tìm bug vô giá trị.** Mỗi nhóm ở mục 1 đều được dán nhãn VÙNG TIỀN / VÙNG $0 theo bảng thưởng thật (mục 5.2b). Nghi vấn rơi vào vùng $0 → chuyển backlog nội bộ, KHÔNG tiêu giờ hunt bounty.
>
> Ba trục độc lập (cùng tư duy với [SKILL: bug-taxonomy]):
> 1. **NHÓM** — bug thuộc loại gì (mục 1–3).
> 2. **PHÁT HIỆN** — tìm ra nó bằng gì (mục 4).
> 3. **CHỨNG MINH** — xác nhận có thật + nguy hiểm cỡ nào + tiền cỡ nào (mục 5).
>
> Liên quan: [SKILL: bug-taxonomy] (taxonomy tổng quát — mục 3.5 Security là bản rút gọn của skill này) · [SKILL: pentest-verification] (xác minh finding pentest đã fix chưa) · [SKILL: artex-pentest] (quy trình pentest định kỳ).
>
> Nguồn: tổng hợp và diễn đạt lại từ CWE Top 25 2025 (MITRE/CISA, 39.080 CVE), OWASP Top 10 (Web 2021, API 2023, LLM 2025), và bảng thưởng thật của MSRC (Azure — cập nhật 30/11/2026, Hyper-V, Open Source, Copilot). Không chép nguyên văn, không tuyên bố đầy đủ tuyệt đối; bảng thưởng thay đổi liên tục — luôn tra trang chương trình trước khi nộp.

---

## 0. Cách đọc nhanh

Trả lời 4 câu hỏi theo thứ tự:

1. **"Bug này thuộc nhóm nào?"** → mục 1. Chỉ có CWE/OWASP ID? → bảng ánh xạ mục 2–3.
2. **"Nhóm này trả tiền không?"** → mục 5.2b (MONEY MAP). Vùng $0 → dừng hunt bounty.
3. **"Tìm nó cần chuẩn bị gì?"** → mục 4 (tầng A–D).
4. **"Chứng minh thế nào, bậc tiền bao nhiêu?"** → mục 5 (P0–P3, severity, quy tắc bậc tiền).

---

## 1. Bản đồ 11 nhóm lỗ hổng

> Mỗi nhóm: các loại bug + CWE ID + dấu hiệu nhận biết. Nhãn tiền của từng nhóm xem MONEY MAP mục 5.2b; thứ tự nhóm không phải thứ tự ưu tiên hunt (xem mục 6).

### 1.1 Nhóm M — Memory Safety (C/C++/Rust `unsafe`/native extension)

- **Out-of-bounds write** (CWE-787), stack overflow (121), heap overflow (122), classic buffer copy (120) → RCE.
- **Out-of-bounds read** (125) → rò bộ nhớ, bypass ASLR.
- **Use-after-free** (416), double free (415) → RCE.
- NULL pointer dereference (476) → crash/DoS (thường $0 trừ khi crash host không hồi phục — xem 5.2b).
- Uninitialized use (457) → rò dữ liệu; type confusion (843) → RCE.
- Integer overflow/underflow dẫn tới tràn bộ đệm (190), format string (134).
- **Dấu hiệu**: `memcpy`/`sprintf`/`strcpy` không kiểm độ dài, index từ user input, pointer arithmetic thủ công, parser tự viết (protocol, image, font), module native trong ngôn ngữ quản lý bộ nhớ.
- **Tìm bằng**: fuzzing (libFuzzer/AFL + ASan/MSan/UBSan) + review vùng parse.
- **Điểm tiền đặc biệt**: cùng là RCE, tiền phụ thuộc **kịch bản** — Hyper-V L1 Guest Escape $250k, L2 $150k, RCE thường thấp hơn hẳn (5.2b).

### 1.2 Nhóm I — Injection & dữ liệu không tin cậy

- SQL injection (89); NoSQL injection (operator `$where`/`$ne`); OS command injection (78); code injection/eval (94); template injection SSTI (1336); EL injection (917); LDAP (90)/XPath (643).
- **XSS** (79): reflected / stored / DOM / mXSS. ⚠️ Chỉ stored/DOM có impact thật mới thuộc vùng tiền; reflected cần victim click thường rơi Important-Thấp hoặc Moderate ($0 ở nhiều bảng).
- Header injection (113) → CRLF (93); log injection (117).
- **Nguồn dữ liệu độc**: query param, body, header, cookie, URL path, tên file, giá trị DB (second-order), API bên thứ ba, metadata PDF/image.
- **Dấu hiệu grep**: nối chuỗi vào query, `eval`/`exec`, `innerHTML` với dữ liệu user, `subprocess(..., shell=True)`, `Runtime.exec`, template render chuỗi user, ORM `raw()`.
- **Tìm bằng**: 🟢 A nếu nối chuỗi trực tiếp; 🟡 B nếu cần bypass encoder/sanitizer/WAF.

### 1.3 Nhóm W — Web platform & browser

- **CSRF** (352); **open redirect** (601); clickjacking (1021); CORS sai (942); cookie thiếu flags (614/1004).
- Web cache poisoning/deception; request smuggling (436); host header injection; subdomain takeover; DNS rebinding (350); `postMessage` không kiểm origin (346).
- **File**: unrestricted upload (434); path traversal (22); zip slip (23); LFI (98); symlink race (59); **XXE** (611).
- **Dấu hiệu**: redirect theo param không whitelist, unzip không sanitize entry name, XML parser bật external entities, `addEventListener('message')` không kiểm `origin`.
- **Tìm bằng**: 🟢 A cho cấu hình; 🟡 B cho smuggling/poisoning (Burp).
- **Cảnh báo tiền**: CSRF/clickjacking/security header đơn thuần là **vùng $0** ở hầu hết chương trình — chỉ chơi nếu leo lên được impact (chiếm tài khoản, đọc dữ liệu).

### 1.4 Nhóm A — Authentication & Session

- Missing authentication cho chức năng nhạy cảm (306); brute force không giới hạn (307).
- **Password reset**: token đoán được, không hết hạn, host header injection trong link reset.
- **MFA bypass**: remember-me cấp lại phiên, OTP không giới hạn, race verify OTP.
- **JWT**: không verify chữ ký (347); `alg: none` (347); key confusion RS256→HS256; `kid` injection; thiếu `exp`/`aud`/`iss`.
- **Session**: fixation (384); không invalidate sau logout/đổi mật khẩu (613); TTL vô hạn.
- **OAuth/OIDC**: thiếu `state`; `redirect_uri` lỏng (601); thiếu PKCE; token trong URL/log.
- **SAML**: signature wrapping; so sánh secret không constant-time (208).
- **Dấu hiệu**: `jwt.decode()` không cố định `algorithms`, `verify=False`, token trong URL.
- **Vị trí tiền**: "Authentication Issues" là hạng mục trả thưởng top (Azure Critical Complete = $30k).

### 1.5 Nhóm Z — Authorization & Isolation (nhóm "ăn thưởng" nhiều nhất trong bounty cloud/API)

- **Missing authorization** (862); **incorrect authorization** (863); **IDOR/BOLA** (639, API1); **BFLA** (API5); **BOPLA** (API3, mass assignment 915).
- Vertical privilege escalation (269); forced browsing; role kế thừa sai.
- **Multi-tenant isolation**: thiếu `tenant_id` trong query; cache/index không tách tenant; file storage chéo tenant; rà dữ liệu qua pagination/export.
- Lệch authz ở một HTTP method, một route cũ (API v1), một đường bypass gateway.
- **Dấu hiệu**: handler query thẳng theo `:id` không có `WHERE owner_id/tenant_id`; decorator authz có ở 19/20 endpoint tương tự; check quyền chỉ ở FE/gateway.
- **Chứng minh**: 2 tài khoản test — A đọc/ghi object của B; bằng chứng = request + response log + screenshot.
- **Vị trí tiền**: EoP/Access Control là hạng mục Critical của mọi bảng cloud; chéo tenant có dữ liệu enterprise = nhân thưởng trong các sự kiện kiểu Zero Day Quest.

### 1.6 Nhóm S — SSRF & truy cập mạng phía server

- **SSRF** (918, API7): full-response vs blind; **cloud metadata** (169.254.169.254) → credential theft (Critical); internal service; port scan nội bộ.
- **Bypass allowlist**: DNS rebinding; redirect sang nội bộ; URL parser confusion (`http://trusted@evil.com`, `0x7f.1`); scheme độc (`gopher://`, `file://`).
- Biến thể: webhook URL tùy ý, import từ URL, fetch ảnh/PDF backend, SSO callback.
- **Chứng minh**: callback server **tự kiểm soát**; không quét nội bộ thật ngoài scope; với metadata chỉ chứng minh tới mức nhận diện lệnh gọi, không đọc credential thật.
- **Vị trí tiền**: SSRF chạm được metadata/credential = Critical; blind SSRF vô hại = thường Moderate ($0).

### 1.7 Nhóm L — Business Logic, Race & Lạm dụng

- **Race/TOCTOU** (367): double spend, mã giảm giá dùng nhiều lần, OTP race, nạp ví song song.
- Thiếu **idempotency** → replay, webhook gửi lại xử lý trùng.
- **Price/logic tampering**: giá client-side, số lượng âm, stacking coupon.
- **Workflow bypass**: bỏ bước thanh toán, lùi trạng thái state machine.
- **Unrestricted business flows** (API6): bot đăng ký, spam (vùng $0), lạm dụng tặng thưởng (có tiền nếu mất tiền thật).
- Không giới hạn tài nguyên (770, API4): ReDoS (1333/1855), zip bomb (409), GraphQL depth — **vùng $0** ở hầu hết chương trình cloud.
- **Chứng minh**: script N request đồng thời + luật nghiệp vụ rõ. Race chứng minh được mất tiền/quyền = Important-Critical; chứng minh không được = P2 ($0 bounty).

### 1.8 Nhóm K — Crypto & Secret

- Hash mật khẩu yếu (327/916 — MD5/SHA thuần thay vì Argon2/bcrypt); thiếu salt (759); ECB; IV/nonce tái sử dụng (329).
- **PRNG yếu** sinh token (338); hardcode key/secret (321/798); secret trong log/repo/bundle (200).
- Padding oracle; MAC không constant-time (208); TLS verify tắt (295).
- **Dấu hiệu grep**: `Math.random` gần chữ "token", `MD5`, `DES`, `ECB`, private key trong repo (gitleaks).
- **Vị trí tiền**: crypto sai **dẫn tới bypass/xác thực giả mạo** = "Authentication Issues" ($15–30k); crypto yếu thuần túy không chứng minh được bypass = P2, không bounty.

### 1.9 Nhóm C — Cấu hình, Hạ tầng, Supply chain & Lộ dữ liệu

- **Misconfiguration** (A05, API8): debug mode prod; actuator/swagger/admin public; default credentials; verbose stack trace (209).
- **IAM cloud**: role `*`, bucket public, k8s RBAC sai, container escape, serverless quyền thừa.
- **Info disclosure** (200): PII trong URL/log; field nhạy cảm trả thừa; `.git`/backup/source map lộ (541); endpoint ẩn còn sống (API9).
- **Supply chain** (A08): dependency độc hại, typosquatting, **dependency confusion** (⚠️ out-of-scope ở MSRC), poison CI runner; unsafe deserialization (502).
- **Vị trí tiền**: info disclosure dữ liệu nhạy cảm/credential live = Important-Critical; metadata vô hại (IP, stack trace phổ thông) = $0.

### 1.10 Nhóm AI — LLM & hệ thống AI (OWASP LLM Top 10 2025)

- **Prompt injection** trực tiếp/gián tiếp (LLM01). ⚠️ Chỉ tính khi có **security impact lên người dùng/tenant khác**; injection tự hại chính attacker = $0.
- **Insecure output handling** (LLM05): output model nối thẳng render/exec → XSS, command injection qua tool call (vùng tiền khi impact chéo).
- **Excessive agency** (LLM06): agent ghi/xóa/gửi không confirmation → lợi dụng khi bị inject (vùng tiền cao — dạng agentic abuse).
- **Sensitive information disclosure** (LLM02): RAG/vector index không lọc ACL → chéo tenant (dạng được thưởng nhiều nhất nhóm AI).
- **System prompt leakage** (LLM07): thường $0, chỉ đáng báo khi kèm lộ secret/credential.
- Unbounded consumption (LLM10), vector weakness (LLM08).
- **Không phải security bug ($0)**: hallucination (LLM09), nội dung sai, model "giả vờ chạy code".
- **Chuẩn severity**: Microsoft Vulnerability Severity Classification for AI Systems — impact cụ thể, không cảm tính.

### 1.11 Nhóm B — Mobile & Client-heavy (tóm tắt)

- Lưu token/PII plaintext (922); exported component/IPC lộ; deeplink không validate; WebView JS bridge lộ; backup flag bật.
- SSL pinning bypass trên máy jailbreak/root = **không phải bug** ($0).

---

## 2. Ánh xạ nhanh: CWE Top 25 2025 → nhóm

| Rank | CWE | Tên | Nhóm |
|---|---|---|---|
| 1 | 79 | XSS | I |
| 2 | 89 | SQL Injection | I |
| 3 | 352 | CSRF | W |
| 4 | 862 | Missing Authorization | Z |
| 5 | 787 | Out-of-bounds Write | M |
| 6 | 22 | Path Traversal | W |
| 7 | 416 | Use After Free | M |
| 8 | 125 | Out-of-bounds Read | M |
| 9 | 78 | OS Command Injection | I |
| 10 | 94 | Code Injection | I |
| 11 | 120 | Classic Buffer Overflow | M |
| 12 | 434 | Unrestricted File Upload | W |
| 13 | 476 | NULL Pointer Dereference | M |
| 14 | 121 | Stack-based Buffer Overflow | M |
| 15 | 502 | Deserialization of Untrusted Data | I/C |
| 16 | 122 | Heap-based Buffer Overflow | M |
| 17 | 863 | Incorrect Authorization | Z |
| 18 | 20 | Improper Input Validation | I (cha) |
| 19 | 284 | Improper Access Control | Z (cha) |
| 20 | 200 | Exposure of Sensitive Information | C |
| 21 | 306 | Missing Authentication | A |
| 22 | 918 | SSRF | S |
| 23 | 77 | Command Injection | I |
| 24 | 639 | Authorization Bypass qua User-Controlled Key | Z |
| 25 | 770 | Allocation Without Limits | L |

---

## 3. Ánh xạ OWASP → nhóm

**OWASP Web Top 10 2021:** A01 Broken Access Control → Z · A02 Cryptographic Failures → K · A03 Injection → I · A04 Insecure Design → L · A05 Security Misconfiguration → C · A06 Vulnerable Components → C · A07 Identification & Authentication Failures → A · A08 Software & Data Integrity → C · A09 Logging & Monitoring → C · A10 SSRF → S.

**OWASP API Top 10 2023:** API1 BOLA → Z · API2 Broken Authentication → A · API3 BOPLA → Z · API4 Unrestricted Resource Consumption → L · API5 BFLA → Z · API6 Sensitive Business Flows → L · API7 SSRF → S · API8 Misconfiguration → C · API9 Improper Inventory → C · API10 Unsafe Consumption of APIs → I/C.

**OWASP LLM Top 10 2025:** LLM01 Prompt Injection → AI · LLM02 Sensitive Info Disclosure → AI/Z · LLM03 Supply Chain → C · LLM04 Data & Model Poisoning → AI (khó chứng minh từ ngoài) · LLM05 Improper Output Handling → AI/I · LLM06 Excessive Agency → AI/L · LLM07 System Prompt Leakage → AI (thường $0) · LLM08 Vector & Embedding Weakness → AI/Z · LLM09 Misinformation → không phải security bug · LLM10 Unbounded Consumption → AI/L.

---

## 4. Trục PHÁT HIỆN: bug bảo mật cần gì để tìm ra? (tầng A–D)

> Tương tự mục 6 của [SKILL: bug-taxonomy], áp riêng cho bảo mật. Chỉ đầu tư tầng 🟡 cho nghi vấn đã qua Bộ lọc tiền (mục 6 bước 0).

- 🟢 **Tầng A — Đọc code/grep là thấy** (rẻ nhất, chạy trước mọi thứ):
  Hardcoded secret; SQL/command nối chuỗi; `jwt.decode` không cố định alg; CORS `*` + credentials; debug mode prod; `Math.random` sinh token; thiếu `tenant_id` trong query; `innerHTML` với dữ liệu user; hash MD5.
  Công cụ gần như miễn phí, chạy **trước** agent: Semgrep/CodeQL, gitleaks/trufflehog, `npm audit`/`pip-audit`, linter rule theo pattern repo.
- 🟡 **Tầng B — Cần dựng kiểm chứng**:
  Memory bug (fuzz + sanitizer); race (2 request đồng thời); SSRF (callback server); authz chéo tenant (2 tài khoản lab); XSS (payload lab); JWT forgery; deserialization (payload benign).
  Nguyên tắc bounty: **PoC chạy được mới là bằng chứng chấp nhận** — và PoC phải tái hiện **không phụ thuộc debugger** (chuẩn Hyper-V: PoC cần debugger để treo thread/sửa memory chỉ tính mức thấp).
- 🔵 **Tầng C — Cần luật nghiệp vụ/tài liệu**:
  Endpoint public là chủ ý? Rate limit bao nhiêu là "đủ"? Ai sở hữu object X? Scope chương trình nhận loại nào? — cần threat model, docs, trang bounty program.
- 🔴 **Tầng D — Cần dữ liệu hệ thống thật**:
  Dữ liệu chéo tenant thật trong prod, cấu hình IAM thật, traffic thật. Chỉ đo khi được cấp dữ liệu ẩn danh/trace — không tự khai thác prod (mục 5.4).

| Nhóm | Tầng chủ đạo | Chuẩn bị |
|---|---|---|
| I (Injection) | 🟢 A (+🟡 B khi có sanitizer) | Semgrep, payload list |
| Z (Authz/IDOR) | 🟢 A (thấy thiếu) + 🔵 C (biết ai được gì) | Ma trận quyền, 2 tài khoản test |
| M (Memory) | 🟡 B | Fuzzer + sanitizer, review parser |
| A (AuthN) | 🟢 A + 🟡 B | Lab JWT/session, checklist reset flow |
| W (Web platform) | 🟢 A + 🟡 B | Burp, checklist header/cookie |
| S (SSRF) | 🟡 B | Callback server tự kiểm soát |
| L (Logic/race) | 🟡 B + 🔵 C | Script đồng thời + spec nghiệp vụ |
| K (Crypto) | 🟢 A + 🟡 B (oracle) | gitleaks, crypto lint |
| C (Config/supply chain) | 🟢 A + 🔴 D | Scanner IAM, secret scan CI |
| AI (LLM) | 🟡 B + 🔵 C | Test tenant riêng, chuẩn severity AI |
| B (Mobile) | 🟢 A + 🟡 B | apk/ipa unpack, device lab |

---

## 5. Trục CHỨNG MINH: mức bằng chứng + severity + MONEY MAP + out-of-scope

### 5.1 Mức bằng chứng P0–P3

| Mức | Ý nghĩa | Ví dụ |
|---|---|---|
| **P0 — Exploit end-to-end** | PoC chạy được (không cần debugger), tái hiện impact thật trên bản mới nhất đã vá | IDOR đọc đơn hàng user khác; UAF → RCE; SSRF lấy credential metadata |
| **P1 — Chứng minh điều kiện** | PoC một phần + phân tích chuỗi impact còn thiếu gì và vì sao hoàn tất được | SSRF chạm internal nhưng chưa đọc credential; XSS sau 1 click admin |
| **P2 — Lý thuyết/có điều kiện** | Cần điều kiện khó, chưa có PoC, hoặc chỉ hardening | "Bypass nếu admin tự nhập link"; thiếu security header |
| **P3 — Không phải security bug** | Không có security impact | Spam, self-XSS, hallucination |

Quy tắc bounty-grade: **P0** thưởng tối đa theo bảng; **P1** có thể được thưởng thấp hơn tùy chương trình; **P2/P3** = $0 bounty, chỉ dùng cho backlog nội bộ.

### 5.2 Severity (CVSS + chuẩn Microsoft: Critical / Important / Moderate / Low)

- **Critical**: RCE chéo user không cần tương tác; bypass auth hoàn toàn; chéo tenant quy mô lớn; SSRF lấy credential cloud; guest escape (Hyper-V).
- **High/Important**: stored XSS; IDOR dữ liệu PII; authz thiếu ở chức năng nhạy cảm; SQLi; leak secret live.
- **Medium/Moderate**: reflected XSS (cần click); CSRF impact vừa; info disclosure nội bộ; enumeration.
- **Low**: thiếu header, logout CSRF, NULL deref 1 request, info leak vô hại.
- Nguyên tắc: **severity theo impact cuối cùng, không theo tên loại bug**.
- ⚠️ Quy tắc tiền: **Moderate và Low = $0** trong bảng thưởng MSRC (Azure, Open Source, Copilot đều vậy). Chỉ Critical/Important đáng nộp bounty.

### 5.2b MONEY MAP — đối chiếu nhóm bug với hạng mục thưởng thật (bắt buộc đọc trước khi hunt)

> Bảng dưới đối chiếu với bảng thưởng MSRC thật (số liệu tại thời điểm 12/2026; **bảng thay đổi liên tục — luôn tra trang chương trình trước khi nộp**).

| Nhóm | Hạng mục thưởng thật (root cause/scenario) | Tiền đỉnh thật (Critical + Complete) | Vùng tiền? |
|---|---|---|---|
| M → RCE theo **kịch bản L1 Guest Escape** | RCE (Hyper-V) | **$250.000** có exploit / $200.000 không exploit / $20.000 Not Complete | ✅ đỉnh bảng — nhưng phải đúng kịch bản escape |
| M → RCE thường (app/service) | RCE | $40k–tương đương bảng từng chương trình | ✅ |
| M → crash transient, NULL deref 1 request | DoS | $0 (Hyper-V chỉ trả DoS crash host không hồi phục $15k) | ❌ |
| I → Injection/Deserialization | "Injection (Code Injection)", "Deserialization of Untrusted Data" (Azure) | **$40.000** | ✅ |
| I → XSS stored/DOM có impact | XSS row | Important = có tiền ($10–20k tùy bảng); Moderate = $0 | ⚠️ chỉ khi impact thật |
| I → XSS reflected cần click | XSS row | Thường Moderate → $0 | ❌/⚠️ |
| A → AuthN bypass, JWT/session/reset | "Authentication Issues" (Azure) | **$30.000** | ✅ |
| Z → EoP/IDOR/BOLA chéo tenant | EoP, Improper Access Control | $20–40k tùy bảng; chéo tenant dữ liệu enterprise hay được nhân thưởng | ✅ nhóm ăn thưởng nhiều nhất |
| S → SSRF lấy credential metadata | SSRF / Info Disclosure | Critical của bảng cloud | ✅ |
| S → blind SSRF vô hại | SSRF | Thường Important-Thấp | ⚠️ |
| C → info disclosure dữ liệu nhạy cảm/credential live | Info Disclosure (Hyper-V: $25k) | $20–25k | ✅ |
| C → header sai, stack trace, metadata vô hại | — | $0 | ❌ |
| W → CSRF/clickjacking/cookie flags đơn thuần | CSRF | $0–rất thấp | ❌ |
| W → upload/traversal dẫn tới RCE | RCE qua upload | $40k (như Injection) | ✅ khi leo tới RCE |
| L → race chứng minh được mất tiền/quyền | EoP/Authentication | $15–30k | ✅ nếu chứng minh được |
| L → ReDoS, zip bomb, GraphQL depth, spam | DoS / Abuse | $0 ở chương trình cloud | ❌ |
| K → crypto sai dẫn tới bypass | "Authentication Issues" | $15–30k | ✅ |
| K → crypto yếu thuần túy không bypass | — | P2 → $0 | ❌ |
| AI → lộ dữ liệu chéo tenant qua RAG, agentic abuse | Info Disclosure (AI), EoP (AI) | $10–30k | ✅ |
| AI → prompt injection tự hại, system prompt leak, hallucination | — | $0 + out-of-scope | ❌ |

**Ba quy tắc chấm bậc tiền** (áp khi soạn báo cáo):
1. **Kịch bản > cơ chế**: cùng một bug, dựng kịch bản impact cao nhất mà nó thật sự cho phép (RCE app → thử leo guest escape; SSRF blind → thử chạm metadata). Tiền theo kịch bản, không theo tên bug.
2. **Exploit chạy được = +1 bậc**: Hyper-V trả $250k có exploit vs $200k không có. PoC phải tái hiện **không phụ thuộc debugger**. Đầu tư thêm 1–2 ngày hoàn chỉnh exploit có thể đáng +$50k.
3. **Complete ×10**: mọi bảng đều có cột Not Complete = 10% giá trị ($40k → $4k; $250k → $20k). Viết báo cáo Complete là "tăng thưởng ×10 rẻ nhất".

**Bộ lọc 3 câu trước khi đụng tay vào 1 nghi vấn:**
1. Nhóm này có nằm trong bảng thưởng hiện hành của chương trình không? (VÙNG TIỀN ✅ hay VÙNG $0 ❌?)
2. Kịch bản impact cao nhất đạt Critical/Important không? (Moderate/Low = $0.)
3. Tôi chứng minh được P0 — PoC chạy không cần debugger — không?

→ ≥1 câu "không": chuyển backlog nội bộ, **không tiêu giờ hunt bounty**.

### 5.3 Out-of-scope phổ biến (đừng nộp bounty cho các loại này)

- Spam, social engineering, phishing, tấn công vật lý, DoS/brute-force thuần túy.
- Self-XSS; thiếu security header đơn thuần; tab-nabbing; logout CSRF; nội dung không kiểm duyệt.
- Lý thuyết không PoC; cấu hình sai của user; action bất thường của victim.
- Dependency confusion; bug bên thứ 3 không chứng minh impact lên dịch vụ mục tiêu; bug chỉ local machine (trừ desktop app trong scope).
- Token test/hết hạn không live; metadata vô hại (IP, tên server, stack trace phổ thông).
- **AI**: prompt injection không hại ai ngoài attacker; leak system prompt đơn thuần; hallucination.
- Bug trong samples/tutorials/demo/hackathon repo; endpoint inventory cũ đã công bố.
- ⚠️ Out-of-scope đổi theo chương trình và thời điểm — VD Azure 12/2026 loại thêm Intune, lỗi CSP headers, kịch bản cần role đặc quyền cao, extension bên thứ 3. Đọc trang chương trình trước khi nộp; out-of-scope chương trình A có thể vẫn nhận thưởng qua Standard Award Policy.

### 5.4 An toàn khi nghiên cứu (ROE / Safe Harbor) — bất di bất dịch

1. Chỉ test trên **tài khoản/tenant/lab của mình**; không đụng dữ liệu khách thật.
2. Vô tình truy cập dữ liệu nhạy cảm → **dừng ngay, báo MSRC/chủ hệ thống, xóa, ghi nhận trong báo cáo**; không chia sẻ tiếp.
3. Không DoS, không brute force lên prod, không social engineering, không quét nội bộ ngoài scope.
4. Payload benign (canary string); không xóa/sửa dữ liệu thật; theo Rules of Engagement + Safe Harbor của từng chương trình.
5. Tuân **CVD**: báo cáo riêng tư đến khi vá; PoC chi tiết giữ kín thêm 30 ngày sau khi fix công bố; không đặt SLA riêng (mất quyền thưởng).

---

## 6. Quy trình dùng skill này (bắt đầu bằng Bộ lọc tiền)

**Bước 0 — BỘ LỌC TIỀN (làm trước mọi thứ):**
1. Xác định chương trình/scope định hunt → mở trang chương trình, đọc **bảng thưởng hiện hành + out-of-scope** (bảng đổi liên tục — VD Azure đổi bảng ngày 30/11/2026).
2. Chỉ giữ nhóm nằm trong **VÙNG TIỀN** (5.2b): Z → I (Injection/Deserialization) → A → S (SSRF→credential) → M (theo kịch bản escape) → AI (chéo tenant) → L (race mất tiền) → K (crypto→bypass) → W (chỉ khi leo tới RCE).
3. Loại khỏi danh sách hunt: CSRF/headers đơn thuần, ReDoS/DoS web, reflected XSS cần click, info leak vô hại, NULL deref transient, self-XSS, system prompt leak, hallucination, spam.
4. Với mỗi nghi vấn còn lại, tự trả lời 3 câu ở 5.2b — không đạt → backlog nội bộ.

**Bước 1 — Chọn bề mặt**: web app / API / binary / AI service / cloud infra / mobile → lọc nhóm áp dụng.

**Bước 2 — Chạy tầng 🟢**: grep/Semgrep/gitleaks theo bảng dấu hiệu từng nhóm → danh sách nghi vấn rẻ tiền, loại ngay cái có kiểm soát chặn rõ ràng.

**Bước 3 — Chạy tầng 🟡** cho nghi vấn có tiềm năng impact cao nhất trước — ưu tiên theo tiền: **Z (authz chéo) → I (injection/deser) → S (SSRF→metadata) → A (authn bypass) → L (race/logic mất tiền) → M (memory, theo kịch bản escape) → AI → K → W**. Mỗi nghi vấn: dựng lab, viết PoC benign, ghi output verbatim.

**Bước 4 — Chấm chứng minh**: gán P0–P3 (5.1) + severity (5.2) + hạng mục tiền và bậc tiền theo 5.2b (kịch bản > cơ chế; exploit chạy được +1 bậc; Complete ×10). Out-of-scope → đánh dấu, không nộp bounty.

**Bước 5 — Tổng hợp báo cáo**: mỗi finding = (nhóm:subtype, CWE ID, hạng mục thưởng khớp, file:line, kịch bản từ trạng thái sạch, PoC path, impact cuối cùng, severity, mức P, ước lượng bậc tiền). Báo cáo Complete gồm: loại bug, version/platform, bước tái hiện, PoC, root cause, exploitability, impact.

---

## Cách dùng (labeling & phòng ngừa)

1. Sau mỗi finding/fix, gắn nhãn: `sec:authz/idor`, `sec:injection/sqli`, `sec:web/xss-stored`, `sec:authn/jwt-alg-none`, `sec:logic/race-redeem`, `sec:memory/uaf`, `sec:crypto/weak-prng`, `sec:llm/prompt-injection-indirect`… kèm **CWE ID + mức P + severity + hạng mục tiền (5.2b) + file:line**.
2. Đếm pattern lặp theo nhãn; nhóm lặp nhiều → thêm **guard hệ thống**: constraint DB (`tenant_id` + unique), central authz middleware, ORM parameterized, secret scanner trong CI, Semgrep rule theo pattern repo, CSP chuẩn, rate limit + idempotency key toàn cục, sandbox cho LLM tool-call.
3. Khi hunt bounty: tuyệt đối đi qua Bộ lọc tiền (bước 0) trước khi đầu tư tầng 🟡; đối chiếu scope từng chương trình trước khi nộp; out-of-scope chương trình A có thể vẫn nhận thưởng theo Standard Award Policy — cứ nộp đúng portal, đừng tự loại khi chưa chắc.

## Nguồn tham khảo

- MITRE & CISA, *2025 CWE Top 25 Most Dangerous Software Weaknesses* (39.080 CVE, 6/2024–6/2025). https://cwe.mitre.org/top25/archive/2025/2025_cwe_top25
- OWASP, *Top 10 Web Application Security Risks 2021*. https://owasp.org/Top10/
- OWASP, *API Security Top 10 2023*. https://owasp.org/API-Security/editions/2023/en/0x11-t10/
- OWASP, *Top 10 for LLM Applications 2025*. https://genai.owasp.org/llm-top-10/
- OWASP, *ASVS 4.0.3*. https://owasp.org/www-project-application-security-verification-standard/
- Microsoft MSRC, *Bounty Program Guidelines* (out-of-scope, CVD, Safe Harbor, Standard Award Policy). https://www.microsoft.com/en-us/msrc/bounty-guidelines
- Microsoft MSRC, bảng thưởng từng chương trình (tra hiện hành trước khi nộp): Azure (cập nhật 30/11/2026 — root cause categories, bỏ High Impact Scenarios), Hyper-V (L1/L2 Guest Escape, cột Functioning Exploit), Open Source, Copilot. https://www.microsoft.com/en-us/msrc/bounty-programs
- Microsoft MSRC, *Requirements for Complete Vulnerability Reports* (hiệu lực 20/10/2026). https://www.microsoft.com/en-us/msrc/requirements-for-complete-vulnerability-reports
- OWASP Cheat Sheet Series. https://cheatsheetseries.owasp.org/
