# Dashboard read model

The Control Plane exposes a single, versioned, read-only operator contract:

- `GET /api/v1/dashboard/v1/snapshot`
- `GET /api/v1/dashboard/v1/history?after=<cursor>&limit=<n>`
- `GET /api/v1/dashboard/v1/stream`
- `GET /api/v1/dashboard/v1/work-history?work=<reference>&before=<reference>&limit=<n>`

## Reading and information hierarchy

The Dashboard answers three everyday questions: what business purpose the Worker serves, what
did the Worker report, and who needs to act next. It uses the existing
server-owned Worker categories and completion criteria. Presentation does not
change the status-request clock, recovery capabilities, delivery authority,
Worker lifecycle or close contract.

| Information | Presentation and meaning |
| --- | --- |
| Business purpose, instruction and latest report | Worker `purpose_text` persists without active Work. Work `purpose_text` is the frozen assignment purpose; `instruction_text` and `latest_report_text` preserve the complete redacted text and paragraph breaks. Short content is immediately visible; long content uses native, keyboard-operable disclosure. The 280-character summary fields remain compatibility previews, never the source of the expanded body. |
| Current progress and next step | Show available Worker-declared values and one current action label. Never repeat protocol state, trajectory and attention owner as equivalent user-facing status rows. |
| Verified completion | Lead with CAO review completion and its timestamp. Later requester acceptance or close bookkeeping is diagnostic history, not an active request for input. A completion claim remains distinct from review. |
| Recovery and automatic supervision | Show an exceptional notice only for an actually present, allowlisted recovery capability. A supervisor whose connection needs updating displays `CAOの接続更新待ち`, rather than active reasoning or a requester decision. Details contain the matching notification evidence; recovery is never a menu of suggested lifecycle operations. |
| Requester consultation | Current `requester_escalation` exposes the blocker, advice or decision needed, resume condition, request time, and notification status. Internal Boundary and message IDs are removed. Handling its notification never means the purpose was achieved. |
| Status requests and runtime clocks | Diagnostic detail only, when applicable to current Work. A status response deadline is a system-owned stall detection threshold, not a promise that an LLM measures elapsed time. Heartbeats, task activity and status responses remain different facts. |
| Connection and models | Collapsed details with effective model/effort once. Show requested values only when different. |
| Missing, zero and obsolete fields | Do not fill the main view with unavailable rows, zero unresolved counts, completed Work's old status requests, or recovery fields without a current recovery action. |

### 3ページの操作と確認手順

1. 上部の3つのページリンクは、同じページを選び直した場合もヘッダーを含む先頭を表示します。担当・状態列・記録への個別リンクはその対象へ移動します。ページ指定のない入口は「Worker一覧」の先頭です。上部リンクと各ページの見出しは「Worker一覧」(`#current-workers`)、「プロジェクトロードマップ」(`#project-board`)、「作業の履歴」(`#history-page`) の順です。Tab で移動して Enter で開けます。再読み込みや戻る・進むでも明示したリンクを優先します。担当リンクは同じ担当カードを開きます。停止済み・移行の担当は専用の折りたたみを開きます。
2. 「Worker一覧」(`#current-workers`) のプロジェクト選択で目的の見出しに移動します。公開名順、未分類は末尾です。状態別の合計リンクや従来の `#working-section` などは該当する最初の列に移動します。狭い画面では案件ごとに横にスクロールします。キーボードでは列の領域に Tab で移り、左右キーでスクロールできます。
3. 各案件で「待機・再開可能」「Worker作業中」「停止・異常」「あなたの確認待ち」「CAOが処理中」「完了」の順に読みます。空列は 0 人と「該当なし」を表示します。行見出しと全列は担当人数です。現役の担当は一人一枚で、完了にも人数の上限はありません。過去の作業は履歴で調べます。
4. 担当名を同じ案件の「Worker作業中」にドラッグすると着手・再開、「待機・再開可能」なら待機の依頼を確認できます。タッチやキーボードでは「詳細」を開き「列へ移動…」で移動先を選びます。確定するまで送信しません。待機は次の報告から後続の指示を控える依頼です。処理結果は更新後の列で確認します。他案件への移動や手動での完了指定はできません。
5. 変更確認には匿名データで `node tests/dashboard_sync.mjs src/cao_control_plane/static/dashboard.js --boards` と `python -m pytest tests/test_dashboard_frontend_contract.py tests/test_dashboard_projects.py tests/test_dashboard_read_model.py tests/test_card_requests.py` を実行します。ローカルの Playwright と Chromium が利用できる環境では `node tests/dashboard_browser.mjs` と `node tests/dashboard_delta.mjs` で実レイアウト、Space、Enter、Escape、履歴からの戻り、差分更新と範囲選択を確認します。前者は320pxと1100px、後者は960pxです。テスト内の通信は匿名の応答に差し替えます。

標準検査 `node tests/dashboard_browser.mjs` では通常入口で一覧を確認し、Tab と Enter でロードマップと履歴へ進んで戻る・進むを確認します。ロードマップから「Worker一覧」を押し、`#current-workers` の表示を待ちます。待機欄の選択欄が2件あり、先頭が表示されていて匿名担当 a に対応することを確認します。

上部リンクの通常操作はブラウザのアンカー位置合わせを止め、ページ切替時だけ履歴を1件追加します。同じページの再選択は履歴を増やしません。標準検査では通常の連続操作に加え、短いボードを再選択してすぐWorker一覧へ切り替える場合と、3ページすべてで下までスクロールしてから切替・再選択する場合を分けます。各回で選択ページとヘッダー上端、スクロール位置0を確認し、個別の履歴から戻って元の対象・選択・開閉を確認します。

差分検査はローカルの Playwright と Chromium で `node tests/dashboard_delta.mjs` を実行します（960×540、匿名の模擬応答）。`#project-board` を明示して開始します。初期接続、上部「Worker一覧」のクリック、切替後の表示確認は各5秒以内です。上部リンクは `pushState` で切り替わるので、選択中のタブ、一覧と作業中カードの表示、スクロール位置0、ヘッダー全体の縦位置を確認します。切り替わらない場合はタイムアウトで失敗します。成功時は選択・開閉・スクロール保持、更新の集約、失敗からの回復、古い依頼と二重送信の防止、再接続の判定まで進み、終了コード0と画面エラーなしを確認します。

### Project index and Futura diagrams

「プロジェクト」で担当を選ぶと、その担当のカードに移動します。
プロジェクトロードマップの「プロジェクト」で案件を選びます。公開対象の範囲で、
登録だけが残る案件、担当だけの案件、担当がいない目標も選べます。全体ゴールが未設定の
場合は案内を表示します。関係図のデータにない案件も、Worker一覧に有効な公開名が
あれば選べます。その場合は「全体ゴール未設定」と表示し、名前から正式な所属や目標、
貢献先、達成を推測しません。元の案件を選び直すと関係図に戻ります。

#### 立体地図

公開された `board.roadmap` の終点と目標がこの案件の公開参照に一致すると、立体地図が開きます。
XY は左の現在地から右の最終ゴールへ進み、下位目標の必要性が高いほど上に表示します。矢印は前提から結果に向き、
凡例と選択中の関係欄で必要・支援・代替（採用、選外、未選択）を区別します。
「次の一手」は着手可能な未完のタスクのうち必須経路を優先し、次に重要度の高いものを案内します。
同名の目標やタスクは、選択欄と「次の一手」の先頭の記号を図の点と照合してください。合流点の記号を優先し、ほかの同名の点には G（目標）や T（タスク）と番号を付けます。上部の「選択中」の予測は、今選んでいるタスクを確認した場合の値です。「次の一手」を押すと推奨タスクの予測に切り替わります。

終点の高さは XY では集計座標 Y、XZ では集計座標 Z です。終点を選ぶと「終点座標」で X・Y・Z を確認できます。未達の必須タスクが増え、換算係数を維持したまま座標が100を超えても、受け取った値をそのまま投影します。個別の評点や進捗率とは区別してください。視点を変えても終点の X 位置と原点からの三次元距離は変わりません。座標が未確定なら位置を補いません。

目標名を押すか、Tab と矢印キーで名前に移り Enter を押します。下位目標では X 位置と倍率を保ち、
約200ミリ秒で X 軸を90度回した正投影 XZ に移ります。動きの抑制時は即時に切り替わります。
タスクは重要度が高いほど上に表示し、網掛けの枠が同じ目標のタスク群です。点は個別の成果、枠は群を表し、
線の両端で関係の対象を示します。同じ位置の点は名前や選択欄で区別できます。
通常表示では、XZ で同じ位置に投影された点には、名前とその点に出入りする線に同じ記号（A、B など）が付きます。
同じ区間を通る線は別々の曲線で描きます。名前を選ぶと、その点を通る経路の線と矢印が太くなります。
共通の前提を選んだときは、記号をたどって分岐先を区別します。曲線の長さは距離や実績に加えません。

タスクを含む小さな計画でも、初めに現在地と終点を見渡せるように「倍率・凡例」を地図の下にまとめます。目印にフォーカスすると全文と状態をプレビューでき、選ぶと地図の下に選択内容が残ります。目印は進行線や矢印、履歴の線を避ける位置を優先します。目印を選ぶと詳細で「現在地発」と「履歴」を区別できます。XZ で履歴の記号が「現在地」に重なる場合は、線をそのままにして記号を文字の右に表示します。左右の X は縦軸とは別の縮尺で、XY と XZ で共通です。
距離は画面の線の長さから測らず、詳細の値で確認します。左の「現在地」の輪から案内線をたどります。全体図では輪と案内線の出だしを空けて目印を配置します。右の終点へ向かう初期の太線は推奨タスクの所属目標から先を示します。
「次の一手」の › の左が XY の目標、右が XZ のタスクです。塗りのある目印が推奨先、枠が選択中の点です。
線上の記号を省き、同じ座標でも別々の目印から選べます。引き出し線の先が実際の点です。
点には、名前の中で他の点と区別できる「受付票を発行する」などの表現を優先し、狭い目印には「受付票」など対象の語を表示します。「受付」と「受付票」のように他の枝にも関連する語があっても、収まる語を優先し、同名の場合は記号で区別します。限定を省くと意味が変わる場合は「案内」「予約」など対象の語を目印にします。時間の上限は「15分以内」のように数字と単位をまとめ、収まらない場合は対象の語を優先します。適切な語が収まらない場合は記号と「目標」「作業」を手掛かりにしてください。目印にフォーカスすると、対象外の条件や時間を含む原文をプレビューで確認できます。選択後は「選択中」に全文が残ります。
図の上に「終点」と「推奨の枝」が並びます。まず終点で目指す成果を読み、推奨の枝の目標と「次の一手」の記号を照合します。「G1 → K、L」なら、推奨タスクの所属は G1 で、その先は下線付きの K と L です。長い原文は末尾まで折り返します。狭い画面では操作欄の上下の余白を詰め、成果と地図を一緒に見渡せるようにしています。点を選んでも推奨の枝は変わりません。
狭い画面では実績・予測・残距離を地図の下にまとめます。選択欄は一行で表示し、図直下の「選択中」で全文と状態を確認できます。
XZ のタスク記号の › の右側は所属目標です。同じ記号と名前の付いた「枠」を引き出し線でたどれます。最終ゴール直属のタスクは「T13›終点」などと表示します。狭い画面でも所属までを一行に収め、複数ある場合は「枠 終点」を目印にまとめて確認できます。選択中のタスクにほかの必要・採用経路があれば、貢献先の目標記号も表示します。
回転後も「選択中」は固定されます。別の目印や枠名にポインターを動かすか、Tab や矢印キーで点にフォーカスすると、別欄の「プレビュー」で全文を読めます。プレビューだけでは予測や選択は変わりません。狭い画面で表示中の枠を順にたどるときは、非表示のWorker一覧の操作用余白を外し、プレビューの伸縮で地図が動くのを防ぎます。
押すと必要な線と採用した代替のうち直接つながる線が最も太くなり、その先の経路も強調されます。XZ でタスクを選ぶと、選択点の輪から太い線と矢印をたどり、直接つながる点の目印や枠を同じ色で確認できます。支援・選外・未選択の線は背景に残ります。拡大・縮小・全体表示は「倍率・凡例」を開いて使います。

XY と XZ では、現在地から右向きの矢印をたどります。必須経路と採用した代替では、確認済みの前提から右の未達の成果へ進む線も「現在地発」として矢印で示します。合流先に別の前提が残る場合も線は残ります。着手できるかは点の状態で確認します。枠の中心が目標の順と逆になるときは目標の点を結びます。
到着先が確認済みになると、その関係は「履歴」に変わります。履歴、支援、選外・未選択の代替には矢印が付きません。点を選ぶと「貢献先」「貢献元」や「候補先」「候補元」で関係の向きを確認できます。同じ X や左側にある未達の必須点も線を残し、「前提」「開く先」でたどれます。

現在地の輪と重なる確認済みの成果は輪の中央の点から選べます。
座標未評価の項目は選択欄から開きます。選択すると効果、達成条件、根拠、辺長を確認できます。
実績は塗りつぶし、選んだタスク確認後の予測は斜線です。全体の残距離、点距離、残りXは別の値です。
現在地の輪から伸びる一点鎖線は座標が確定した最初の必須点（未確認、未達、利用結果の確認待ち）への案内です。その視点で同じ先への現在地発の矢印が見えるときは、案内を重ねません。
「利用結果の確認待ち」は実際に使った結果の確認が残る状態です。目標やタスクを選んで達成条件を確認できます。
初回登録ですべて未確認でも並列の入口を表示し、確認状態や実績は変えません。XYでは目標、XZではタスクも含め、
並列の各経路を示します。支援・選外・未選択を入口にせず、案内を依存関係や距離、実績に加えません。
全タスク確認後に `confirmation_pending=true` が届けば、実績・残距離が空でも両方を「確認待ち」とし、
終点Xが未確定でも最終ゴールの達成条件を図の上に表示します。終点確認後は受信した100%と残距離0を表示します。
それ以外で値がないときは未評価とし、終点の確認が残る100%や残距離0は確認待ちとします。画面で再採点しません。

「担当・条件と記録」から担当名で本人のカード、目標名で条件と記録に進みます。
カードからブラウザの戻る、記録から「関係図のこの枝に戻る」で選択に戻ります。
詳細の「開く先」で最終ゴールを選ぶと、XY で終点が選択され、最終ゴールの効果と達成条件が開きます。
元の枝に戻るときは「XY に戻る」または図内の Escape を使います。元の倍率と位置も復元します。
匿名表示の確認は隔離コピーで `node tests/dashboard_space.mjs --browser screens` を使います。
監督が既設の Playwright と Chromium で実行し、通常配信の検証と区別します。
密集時の画面全体は `node tests/dashboard_space.mjs --browser-dense dense-screens` で、390×844 と 1440×900 の先頭から確認します。
成果と選択経路は `node tests/dashboard_space.mjs --browser-skew result-screens --results` で4幅の画面全体を確認します。初期位置で終点と推奨先の原文が両端と同時に収まり、同名の手動選択と推奨で、輪・太線・接続先・効果・予測が一緒に切り替わることを確認します。
現在地発の確認は `node tests/dashboard_space.mjs --browser-skew current-screens --current` を使います。XY と XZ で A から B と G への矢印、C への案内を確認します。B の確認後は A から B が履歴になり、B から G が現在地発に変わります。

進行方向は `node tests/dashboard_space.mjs --browser-skew direction-screens --direction` で320幅と1280幅を確認します。XY の8辺、XZ の21辺で、近い点や重なる枠の曲線をたどります。「観測12」では「観測13」からの支援と「観測11」への貢献を確認します。

三軸の終点は `node tests/dashboard_space.mjs --browser-skew axes-screens --axes` で320×740と1280×720を照合します。係数を固定した2タスクと6タスクの匿名例で、XY、推奨先を開いた XZ、Escape で復帰した XY の終点、引き出し線、残距離、現在地からの案内を確認します。
左端に達成点が集中する例は `node tests/dashboard_space.mjs --browser-skew origin-screens --origin` で確認します。1024×768、1280×720、1366×768、320×740、390×844 の初期位置で、両方の文末と地図の両端を見比べます。「現在地」の文字と輪、各案内線の最初の24pxに目印が重ならず、推奨先へたどれることを確認します。
文末に成果がある約50文字の2件は `node tests/dashboard_space.mjs --browser-skew long-screens --long-results` で初期位置だけを確認します。320×740では両方が3行、390×844では推奨先が3行になる例です。タブが2段、次の一手が2行のまま、両方の末尾と現在地、終点、推奨経路が同時に見えることを確認します。
長い日本語の目標と2行の推奨、2段のタブは `node tests/dashboard_space.mjs --browser-skew reading-screens --reading` で320×740・390×844・1280×720・1440×900を照合します。初期位置のまま現在地と終点、推奨の枝とその先を確認し、回転後も両端と所属を見比べます。
枠の移動と選択は `--reading` の各幅の `*-focus.json` で確認します。矢印キーから7枠、最後の枠から「安全確認」の点へ移る間のページ位置と地図上端、押下・解放・クリックの対象を照合します。一般語が先に来る長文は `node tests/dashboard_space.mjs --browser-skew meaning-screens --meaning` で、目印と目標全文を照合します。
限定を含む目標は `node tests/dashboard_space.mjs --browser-skew topic-screens --topics` で、XY・XZの目印と、ホバー時と選択後の全文を照合します。
旧版との比較は overview-root の JS・CSS と新検査を隔離した別コピーに置き、`node tests/dashboard_space.mjs --browser-skew before-screens --reading-before` を使います。旧版は初期位置と Enter で開いた XZ の画像・寸法を記録する専用モードです。新版の合否は必ず `--reading` で判定します。
X がゼロの点が多い場合の静止ポインター、重なる7枠と名前は `node tests/dashboard_space.mjs --browser-skew skew-screens` で、390×844・1280×720・1440×900 を照合します。
終点直属の2件は `node tests/dashboard_space.mjs --browser-skew direct-screens --direct`、二桁の所属記号は `node tests/dashboard_space.mjs --browser-skew digits-screens --digits` で320×844も含めて確認します。XZで枠名・所属記号とその下の名前が隣の目印に重ならず、全文と所属をフォーカスで読めることを確認します。

#### 立体地図の入力がない場合の関係図

上の全体ゴールから下へ実線の矢印をたどります。段は最も長い経路の深さです。
合流する目標は一度だけ表示し、矢印の到着順（左から右）に「必要」「支援」「代替」を示します。
公開データでは最初の関係を `parent` と `relation`、残りを `additional_parents` に保持します。
目標名は全文を折り返します。図内のスクロールと「縮小」「拡大」「等倍」「全体表示」で視点を調整します。
初回は等倍で図を左右中央に表示し、更新で図を作り直すときは保存した視点に戻します。
どちらも移動後の図と目標の位置を測り、倍率操作を待たずに親子の線と合流ラベルの位置を合わせます。
上キーで最初に登録した親、下キーで最初の子、左右キーでその親を共有する兄弟に移ります。
クリックまたはEnterで選択した目標への全経路を強調し、図の位置を保ったままポップアップを開きます。

作業状況は同じプロジェクトで貢献先が確定した依頼の公開参照と、現在の作業の
`history_reference` が一致する場合に表示します。作業中の試行や進展の記録、
中断、回答期限超過や停滞、利用者やCAOの判断待ちを区別します。複数の状況は併記します。
兼務中の一件の停滞で担当カードが停止欄に移っても、別の依頼の進行は個別に確認します。
「状況不明」「現在の作業情報なし」から進行や達成を推測しません。選択経路、現在の作業、
Futuraの判定は別々に読みます。図を更新しても同じ案件の倍率と表示位置を引き継ぎます。
ポップアップの担当欄には同一参照を一度だけ表示します。兼務は名前のツールチップと読み上げで確認できます。
「現在の担当なし」のときは別の担当を補いません。所属を照合できない場合や停止済みの場合は移動できません。
担当名を押すと、同じプロジェクトのWorker一覧で本人のカードに移ります。6列の分類は変わりません。
カードで現在の作業と「次の予定」を確認します。予定は作業ごとの進捗報告から公開された
`next_boundary_summary` です。値がなければ「登録なし」とし、他の作業から推測しません。
目的の継続が観測待ちで時刻を登録済みの場合は「次の観測時刻」を別に確認できます。
戻ると元のポップアップに戻ります。「閉じる」またはEscapeで同じノードに復帰します。

目標名の「条件・記録」を押すと「目標の記録」で該当する条件図を開きます。
「貢献先と経路」「この目標の依頼」と過去の達成を確認します。終了した割当の有無は `has_former` で伝えます。
進行中の依頼の履歴ではやり取りを確認し、現在の作業と予定は担当名からカードへ移って確認します。
完了欄の担当の「履歴で確認」で、目的達成の判断に対応する作業を開きます。戻ると元の担当の詳細に戻ります。

未整理の記録がある場合はボードの「未整理の目標と依頼を確認」から整理欄を開きます。
製品ごとの「未整理の依頼」は貢献先が決まっていない依頼です。
所属が不明な個別目標や依頼は「個別目標と依頼の整理」で確認します。
「所属確認待ちの依頼」には所属未確定で旧関連があるものも含みます。
依頼名か参照の一部を入力して絞り込み、前後20件ずつ確認できます。
絞り込みは受信済みのデータに対して行います。案件や貢献先の変更は行いません。

詳細では「関係図を開く」で上から下へ実線の矢印をたどると、入力と利用先、太枠の最終条件を確認できます。
横に収まらない図は左右にスクロールできます。破線の矢印は判定に使わない参考の影響です。
条件を選ぶと詳細に移動し、実施・検証・利用の担当を選ぶと担当カードに移動します。

The browser builds a collapsible index over the six visible Worker categories.
Each entry targets the original card, including its report and history controls.
Only the existing request reference permits card selection for requests.
A display reference is a domain-separated digest used for navigation and focus.

For active production threads the operator snapshot calls the optional
`worker_projects.project_labels_tx(connection, worker_thread_ids)` once.
An explicit label missing from the registry can come from a private
`dashboard-projects.json` object in the state directory, keyed by exact
Worker thread ID with a public label as the value. Missing or unsafe labels
appear under 未分類. The index never infers membership from a folder or name.
The lookup and notes affect presentation only.

The same read transaction uses `goal_graph.current_tx` once per distinct
owner and project scope represented by production specs, including former
Workers. This preserves goals after the last assignment ends. Scopes with no
production spec and goals linked to a currently invisible Worker are omitted.
The optional `shared_goals` list carries the recorded outcome and condition
titles, separate goal and node verdicts, recheck flags, rules, totals and
thresholds, one-based root and input positions, advisory influences and
live roles. A use link alone leaves production and verification unassigned.
Both DTO boundaries validate references, endpoints and nested fields.
No decision, evidence body, private identifier or note file is exported by
the diagram. Views use existing snapshot refreshes and SSE.

### 作業の履歴を探す

上部の「作業の履歴」(`#history-page`) はページ先頭から作業の検索と閲覧だけを表示します。
作業がない場合は「作業の履歴はまだありません。」と表示します。
作業名または担当名で読み込み済みの履歴を絞り込みます。見つからない場合は
「以前の作業を読み込む」を選びます。作業名を選んで指示・報告・レビューを読み、
「以前のやり取りを読み込む」で過去の記録を確認します。元の会話へのリンクは
対応する Mac でサーバーが許可した作業にだけ表示します。
更新通知の後は「履歴を更新」で一覧と選択中の記録を再取得します。

従来の `#recently-completed-section` は一覧、`#work-reader/<history_reference>` は
個別の作業を開きます。選択元が残っていればブラウザの「戻る」で選択元に復帰します。
関係図から開く条件・記録とゴールの履歴は専用表示です。ボードの「ゴールの履歴を開く」
からも履歴に移した目標を確認できます。上部の「作業の履歴」で通常表示へ戻ります。
プロジェクト索引 `#projects`、停止済み担当 `#inactive-section`、技術状態 `#runtime-section`、
最近の変更 `#history-section` はそれぞれ従来のリンクで開けます。これらの表示の切替は
作業、目標、担当、運用記録を書き換えません。
匿名検査は `python -m pytest tests/test_history_navigation.py tests/test_map_history.py` で実行します。

### ゴールを履歴へ移す・一覧に戻す

「全体ゴール」の矢印から達成済みの個別目標を選び、「条件・記録」で目標の記録を開いて名称と条件を確認します。
全体ゴール自体は移動できません。履歴の個別目標を全体ゴールに選ぶ場合は先に復元します。
「履歴へ移す」で対象名と影響を確認して確定します。担当が全員終了した
場合も利用できます。兼務中の担当はそのまま他のゴールを続けられます。
「片付け」は担当のクローズ依頼を開く別操作です。

移動結果の「ゴールの履歴を表示」または元の枝のポップアップの「条件・記録」で
「目標の記録」に移り、「ゴールの履歴」(`#goal-history`) の
該当目標を開きます。製品名、貢献先への経路、条件、依頼を確認します。
履歴の「この目標の依頼」で依頼を選ぶと `#work-reader/<history_reference>` に移ります。
ブラウザで戻ると選んだ依頼に戻ります。元の矢印から履歴を経て依頼を開いた場合は
もう一度戻ると元の枝のポップアップに戻ります。現役の担当を選ぶと「Worker一覧」に移ります。

「一覧に戻す」で復元し、再読後に結果の「復元した目標を表示」を選ぶと、
図にある目標はボードで、図外の目標は未整理の記録で開きます。別製品の枝を開いていた場合も
参照で照合し、同名の別目標を代わりに開きません。対象がまだ見えない場合は
再読み込みし、製品と枝を照合してください。表示場所は共有版のブラウザ間で共通です。
どちらの操作もゴールの判定、根拠、作業履歴、担当、
他のゴールには書き込みません。新しい判定版は未達・再達成を含めて
現役の個別目標として表示します。過去の操作記録は残ります。

操作には既存の所有者認証、有効な依頼先と対象プロジェクトの一致が必要です。
閲覧専用の場合は操作できません。競合時は自動で再送しません。
最新の表示で対象と判定を確認してください。結果が不明なら再読み込みし、
一覧と履歴の両方を確認してから判断してください。

The same origin-checked owner POST to `/dashboard/api/requests` accepts only
`action` (`archive_goal` or `restore_goal`), `display_ref` and `archive_ref` for
this operation. Under the immediate write transaction, re-resolve the active
route, production scope, live bindings and met revision. Compare the reference
bound to this attachment, diagram, revision and last visibility event for this
goal. Unrelated updates never advance this reference. A mismatch returns 409
without a write. A successful change appends one `goal_visibility.changed`
event and returns 204. No Worker notification is created. To verify locally
run `pytest tests/test_card_requests.py -k visibility` with Node on PATH.

### 完了した担当の確認とクローズ

CAOが現行の業務目的を達成と判定し、その判断に対応する作業を確認でき、残務のない担当だけを完了に表示します。全割当を対象に、取消済みを除く各作業について、最新試行が同じ担当で完了し、監督の判定が ok であることを確認します。確認待ち・保留中の別作業、拒否、未解決の境界、結果不明の処理が残れば完了に入りません。作業記録上の waiting_user は、試行と監督判断が確定済みなら本人受理前の記録として残ることがあります。本人の入力が必要な場合は「あなたの確認待ち」です。別作業の達成後も引き継いだ観測予定が残る場合は、ほかに進行中の作業がなければ「待機・再開可能」で次の観測時刻を確認します。

1. 「完了」で担当の「詳細」を開き、目的・達成条件・根拠を確認します。必要なら「履歴で確認」を開きます。
2. 本人認証と対象の操作権限がある場合、「クローズを依頼」を選び、案件・担当・目的を確認して確定します。キャンセルや Escape では送信しません。完了した担当を一括選択で終了する操作はありません。
3. 受付後も担当は残ります。結果不明時は再送せず確認します。CAOが対象と残務を再確認して実際に終了した後に、一覧から消えたことと作業履歴が残ることを確認します。作業の本人受理、削除、個別作業の非表示は行いません。

既存の所有者用 POST `/dashboard/api/requests` に `action=finish`、一人分の `cards` と `completion_ref` を送ります。サーバーは保存時に権限・現目的の判定・割当と表示対象を再照合します。対象の変更や重複は 409、受付は 202 です。受付は CAO 宛てのメッセージ送信です。目標から関連担当を選ぶ操作には別の `goal_finish_ref` を使います。

匿名検査は `python -m pytest tests/test_worker_board.py tests/test_card_requests.py tests/test_dashboard_frontend_contract.py` と `node tests/dashboard_sync.mjs src/cao_control_plane/static/dashboard.js --compact 320`（1100でも実施）です。21人の達成と履歴20件の独立、古い別作業、再割当、取消、連続・重複、権限なし、受付後と終了後の再読を確認します。実画面では両幅で担当の開閉、列の選択、入力と取消、担当への直接移動と履歴からの戻りを確認します。

### Worker finish requests

プロジェクトロードマップで達成した枝を選び、「条件・記録」を押します。
「目標の記録」で同じ目標の「達成」の下にある「片付け」を開きます。
担当と兼務を確認し、依頼するときだけ「関連ワーカーをクローズ」を押します。
キャンセルまたはEscapeでは送信しません。閉じた後は更新後の同じ目標の「片付け」、
操作がなくなった場合はその目標の見出し、目標が消えた場合は目標の記録の見出しに戻ります。
同名の別目標には移りません。続けて別の目標を確認するには、ボードで次の枝の「条件・記録」を開きます。
送信中や更新中は再送せず、更新後の選択と対象を確認します。目標の「履歴へ移す」「一覧に戻す」は別の操作です。

For an active goal with live links and status `met`, a requester with `can_request` can open
「片付け」 directly below 「達成」. The button shares the compact sizing of
「未確認」. Only 「関連ワーカーをクローズ」 in the dialog submits the selected
finish requests. Both controls use the regular accent palette. The dialog groups all
produce, verify and use links by Worker `display_ref` across conditions.
It lists the roles, unavailable and pending cards, and other non-met goals
(including `verify_outcome`). Those shared Workers require explicit opt-in.
Other eligible cards start checked. In this dialog, 「すべて選択」 explicitly
includes shared Workers and selects every eligible card. 「選択解除」 clears
the selection. 「兼務を除いて選択」 replaces the selection with eligible
Workers who have no other non-met goal and no indication of remaining
work. It also reselects qualifying Workers after a manual deselection.
Only goal links establish shared membership. Current work, pending
decisions, paused or scheduled follow-up and insufficient status data are
separate reasons to omit a Worker from this preset. A reviewed completion
with no pending boundary or recovery awaiting only close bookkeeping is
not ongoing work. The close marker alone does not prove review.
A change to the displayed exclusion reason invalidates confirmation.
None of these buttons submits a request or selects pending or unavailable
cards. Individual checkboxes remain editable, and the count
and submit state reflect each change. Empty selections and selections above
50 block submission without truncation. Cancel or Escape discards this
selection independently of the ordinary batch and diagram.

A pending snapshot read suspends goal submission. Reused panels resolve
candidates from the latest committed snapshot. An unrelated update
preserves the open dialog, its checkboxes and the comment. A display
acknowledgment alone does not suspend submission.

While a finish POST is outstanding, the next dialog can open and change
selection. Sending waits for the response and all queued snapshot reads.
A 202 confirms receipt only. Track the submitted Workers by display reference
until the snapshot shows their request. Pending requests, handled finish
requests and uncertain finish deliveries remain unchecked and unavailable.
Handling confirms processing of the request. Neither handling nor absence
from the roster proves a successful close.

Keep unchanged checkbox nodes, selection and comments across goals and
successive updates. A locked row can change request state or leave the
roster. Adopt the new finish reference automatically on removal only when
the diagram differs solely by those departed links and surviving candidates
still match, allowing request progress on locked rows. A different target,
role, warning or other reference change blocks submission. Use
「最新の対象を再確認」 to review the current list in place. Changed and new
rows start unchecked. Missing goal, loss of met status or revoked permission
blocks review until a valid snapshot restores it. Neither refresh nor review
sends a request.

Confirming sends only the
checked card references in one existing `finish` request. This asks CAO
to close the selected Workers, including unfinished Work. It does not
change assignments or verdicts. The [request receiver](dashboard-operator-edge.md)
checks the cards atomically.

For a met goal the server derives an opaque `finish_ref` from the public
goal diagram, the other non-met goals shown for its members and the
member status fields used by the selection preset. These include the
dashboard category, purpose status and supervision, attention reason
and current Work status, review, decision, boundary and recovery fields.
Report text, timestamps, ordering and nonmembers are excluded. The
dialog sends this value as `goal_finish_ref` alongside the selected cards.
Without a valid reference the goal button is unavailable. The reference
is a freshness check only. Existing owner and card checks still apply.

Before recording any notices, the receiver rebuilds this reference from
the live bindings and current operator statuses in the same SQLite write
transaction and verifies every
selected Worker belongs to the matched goal. Loss of achievement, removal
of a member, a new overlap or a change in a member’s selection status
rejects the whole request (409) even with unchanged card references, before
the browser sees the change. The dashboard refreshes and asks for a new
confirmation without replay. Unrelated goal updates do not invalidate
the reference. Individual and ordinary batch requests omit the field
and retain their existing card checks. Refresh previously open clients
when deploying so they pick up the guarded request format.

### Purpose cards

担当名と「詳細」の達成数はカードを閉じても表示されます。分子は達成と判定された条件数、分母は未確認を含む全条件数です。条件を取得できない場合は「達成数不明」と表示します。作業の完了件数やタスク数は達成数に含めません。

「詳細」をクリックするか、Tab で選んで Enter または Space で開閉します。選択欄、依頼状況と対応が必要な理由は外側に残ります。担当名をドラッグする操作は変わりません。列の移動先や完了後のクローズ依頼、大目的、作業と指示、予定、接続情報はカードの中にあります。長文や個別条件はさらに展開できます。個別の担当リンクは同じカードを開きます。差分更新で所属や列が変わっても同じ担当の開閉状態を保ち、選択は有効な依頼参照に限り引き継ぎます。

The expanded Worker card shows 大目的, 到達状態, each 達成条件 with its own verdict,
then 残課題と次の判断. Expand a condition to compare observed evidence
with required evidence and read the linked task titles and reasons. The
count includes only explicit `met` verdicts. Task acceptance supplies no
verdict. The original purpose and authority remain available separately.

The operator snapshot builds `purpose_card` from the current purpose version,
recorded assessments and explicit Work contributions. For existing histories
the incumbent CAO can provide an editorial breakdown in the private state
directory's `dashboard-purpose-cards.json`. Each array entry uses
`worker_thread_id`, `expected_purpose_version`, `decision_digest` (canonical
SHA-256 of the reviewed task-free purpose progress), `purpose`, `outcome`,
`conditions` and `next_decision`. Each condition has `criterion_id`, `condition`,
`required`, `verdict`, `evidence` and `tasks` with `title`, `reason` and an optional
private `work_item_id` for deduplication. Only the CAO supplies historical
links. A newer decision supplies the next step and any explicitly assessed
matching conditions. A changed purpose version excludes the old breakdown.
These notes have no effect on assignments, approvals, timers or completion.
Both response boundaries omit IDs, digests and private notes.

Expanded text keeps its source text as text nodes; it never executes HTML or
Markdown from a report. The existing locator, credential and internal-identity
redaction applies to the entire string before it reaches any client. Full text
does not grant access to artifact bodies or provider transcripts. Native/text
snapshot consumers receive the same full-text fields. The read edge accepts
bounded JSON responses up to 16 MiB so ordinary long reports do not hit the
former preview-sized response ceiling.

The work-history reader is one bounded, scrollable panel with a compact work
index and a selected work's instruction, assignment purpose, latest report and chronological
exchanges. It loads 20 work records and 30 exchanges at a time in the browser;
explicit older-page controls expose all retained pages. The index filter is
clearly scoped to loaded records. Selection, disclosures, focus and scroll
remain stable during unrelated SSE snapshot updates. A separate refresh action
updates the reader; slow, failed or out-of-order history requests cannot block
current Worker updates or replace the selected work with a different result.

### Open a Worker session on the CAO Mac

Run `cao-dashboard install-session-opener` once as the macOS user who owns the
CAO installation. Pass `--config PATH` if the Control Plane uses a custom
configuration. Install Claude Code and sign in to Claude Desktop when opening
Claude sessions. The installer binds this Mac’s CAO database, Python installation
and Claude CLI to a small app in the user’s Applications folder. Re-run it if
those install paths change or the local session opener is updated. The app starts
on a click. Each open request is independent, so selecting a second conversation
also works while a Claude Worker is finishing its turn.

On that Mac, select a Work in **作業の履歴** and click **このセッションを開く**.
The link carries only the selected Work’s existing public history reference.
The app reads the local database in read-only mode and matches the original
provider thread digest to a locally retained session. Codex can open both
plain and Zstandard-compressed rollouts by their original chat ID. Codex handles
its own storage format. The Codex chat link or the official
`claude --desktop --resume` command opens the selected original, interactive chat
without sending a prompt. The same button works for ongoing and completed Work
once its native conversation is recorded and retained on the CAO Mac. The
selected Work shows its reason when the conversation is pending, absent or ambiguous.
Before a Work has a recorded turn, **担当Workerの会話を開く** is available when the
current assignment targets exactly the retained conversation established by a previous
response from that same logical Worker. The reader labels that the new instruction
has yet to produce a response.
Several Work records can lead to the same chat. If a headless Claude Worker
holds that conversation, **回答後にこのセッションを開く** opens the original
chat in Claude Desktop when the Worker's process exits. A local dialog lets the
operator cancel. Multiple clicks for that chat share the pending open. The
opener waits on the Mac's process-exit notification and honors Claude's own
handoff decision. When Desktop already holds the conversation, the opener
focuses its existing chat. An interactive terminal can transfer its conversation
with `/desktop`. Other launch failures report the stage or the provider's
recognized reason locally. Replies to a user's messages appear in the chat. A later CAO instruction
to the same Worker delivers its reply to the supervising conversation. If Codex
Desktop retains the original chat's writer, the existing [runtime recovery](runtime-adapters.md)
can continue that later Work in a successor chat. Each Work link still opens the
chat that executed that Work. Missing or ambiguous source
records produce a local explanation.
The Dashboard receives no native IDs, transcripts or launch capability.
The session belongs to the Mac on which the history was saved.

### Work-history read contract

An empty `work` parameter lists work records in reverse creation order.
`work=<reference>` returns that exact Work and chronological exchanges; `before`
continues the same list toward older records. Limits are 1–100, default 20.
References are deterministic, domain-separated SHA-256 display handles. They
are not database IDs, credentials, Worker command targets, or authority.
Unknown/hidden Work and invalid positions return a bounded error. Each read
checks the Work's immutable production scope. Current principal inventory is
not historical scope: Finish/Delete may remove an active Worker label while
its production Work remains readable with a generic Worker label. This never
puts it back into any active Worker category or count.

Each request opens a fresh SQLite read transaction. Opaque references are
resolved from a minimal retained index; only the selected Work or requested
index page uses the canonical Work projection. Work details and exchanges
share that snapshot, so a concurrent report cannot produce a newer conversation
beside older status fields. History does not rebuild global health audits,
Worker/runtime inventories or event watermarks. There is no history cache.
The snapshot and history share the same Work and close-proof builder, including
cross-Work duplicate-receipt checks; faster reads do not relax completion or
recovery semantics. Regression checks enforce bounded projection work, fresh
reads and exact canonical DTO equivalence independently of machine timing.
The live snapshot first reads lightweight state fields for visible production
Workers. It uses the shared completion classifier and canonical requester-review
bindings to select current Work candidates and the 20 most recent settled
completions before detailed Work reconstruction. Older completed and canceled
Work retains its original ordinal position, so omitting it cannot renumber a
visible card or change timestamp tie ordering. Current candidates still undergo
canonical close-proof verification. Only selected receipt bodies are loaded;
indexed identity counts include unselected Work to reject duplicate proofs.
All selection, detailed state and the event watermark share the same fresh read
transaction. No retained snapshot cache or Worker activity gate is involved.
Finite Dashboard and readiness reads use the HTTP framework's worker pool;
SSE replay also moves its synchronous database read off the event loop. An
in-progress full snapshot or integrity check must not hold up an independent
history selection. A concurrency regression holds each competing reader open
and requires the selected Work to return before that reader is released.

Responses contain only `format`, `items`, `work`, `entries`, `has_more`, and
`next_before`. Index items allow `history_reference`, `work_title`,
`worker_label`, `completed_at`, and `state`; selected `work` uses the same Work
DTO as the snapshot. Exchanges allow only `reference`, `kind`, `occurred_at`,
`text`, and a bounded `outcome`. Sources are Goal revisions, exact-Work/Attempt
Worker reports, CAO instructions, CAO reviews, requester decisions and Boundary
dispositions. Earlier Attempts and revisions remain visible. Event identity
and sequence break timestamp ties; no generic event payload becomes text.
Automatically captured output contributes only its typed report notification
with a matching capture receipt, never the underlying provider transcript.
The edge independently re-applies the allowlist and redaction. No command,
artifact read, filesystem locator, private note store or mutation is added.
The producer and Web/text edge share the public supervisor-state and attention-
reason vocabulary in `dashboard_status.py`. The edge preserves supported states
such as `connection_required` and `cao-connection-required`, including the return
to scheduled supervision after an admitted reconnect; unknown values remain
unavailable. Validate these transitions through the authenticated public edge,
not only the producer DTO or a standalone browser fixture.

Every dashboard surface, including Web, text, and native Codex clients,
consumes this exact JSON representation. Native Codex obtains the same DTO
only through the single MCP resource `cao://dashboard/v1/snapshot`; it has no
Dashboard tools, other resources, event feed, or mutation path. The contract
is an operator visibility edge; it does not provide a conversation or
task-submission UI.

## Authentication and data boundary

Only a `dashboard` principal may call these routes or read the dashboard MCP
resource. A dashboard client must
use a dedicated read-only credential, never a CAO credential. That credential
is rejected from generic REST, dispatcher, A2A, tools, all non-Dashboard MCP
resources, and mutation surfaces; the four versioned routes plus the one
MCP snapshot resource are its only authenticated contracts.
The read model contains a strict `operator` DTO with format
`cao-dashboard-operator/v1`, a locator-free diagnostic summary, and event
envelopes with only event type, aggregate type, timestamp, and opaque cursor.
It never includes event payloads, actor identifiers, correlations, raw task packets,
metadata, artifact locations, commands, credentials, endpoints, or internal
row identifiers.

The operator DTO is Worker-first. The Control Plane supplies six mutually
exclusive ordered Worker arrays: `cao_processing`, `user_confirmation`,
`stopped_or_failed`, `working`, `ready`, and `inactive_workers`. It also
supplies `recently_completed`, the visible subset of the latest 20 supervisor-verified successful
Work results. The deprecated `needs_attention` array is a compatibility-only
aggregate of the first three Worker arrays; no Dashboard surface renders it or
uses it to infer ownership. Existing `counts.needs_attention` likewise counts
that aggregate, while the other count keys retain their v1 meaning and
`counts.current_work_items` counts only current production Work. Every current
production WorkItem also appears in the compatibility alias `work_items`. The
alias is not an all-time Work ledger and a client must never use it to infer a
Worker's category.

The Worker board splits `ready` into two exclusive lanes. Only a server-confirmed
current purpose achievement with no remaining Work supplies `completed_source`,
an opaque history reference. The optional `completion_ref` binds the owner request
to that Worker, decision and checked assignments. The board counts each person
once and never renders `recently_completed` as people. An unresolved completion
check without visible current Work goes to `stopped_or_failed` for reconciliation.

Each Worker record includes `worker_label`, `attention_reason`, `worker_state`,
`runner_adapter`, `runner_model`, `runner_reasoning_effort`,
`runner_requested_model`, `runner_effective_model`,
`runner_requested_reasoning_effort`, `runner_effective_reasoning_effort`,
`runner_availability`, `runner_connection_state`, and
`current_work_items`. A Worker has one server-owned category. CAO-owned Work
with a live scheduled wake or reasoner lease appears in `cao_processing`;
genuine requester-owned input appears in `user_confirmation`; and an
unscheduled CAO obligation, external blocker, at-risk trajectory, or failed
runner appears in `stopped_or_failed`. Healthy Worker-owned current Work
appears in `working`. Current Work always takes precedence over stale runner
inventory. A supervisor-settled result is not current Work when its latest
Attempt is `completed`, its latest CAO review is `ok`, and it has neither an
open supervisor Boundary nor a recovery action.
This rule applies whether the bookkeeping Work state is `waiting_user` or
`completed`: requester-decision, preservation, cleanup, and explicit-close
records remain durable, but their absence alone is not an active requester
input request. A real requester question remains current because it has an
`input_required` Attempt and/or an open Boundary. With no current Work, old
settled, closed, canceled, or failed Work, dead Delivery counts, reviews, and
status requests cannot promote a Worker into an action category. A settled
success remains visible in `recently_completed` until dismissed or outside the window. An active reusable Worker
appears in `ready`, even when its replaceable runtime must reconnect, while a
stopped or revoked Worker appears in `inactive_workers`. A later current Work
makes the Worker actionable again.

`attention_reason` is present only for `cao_processing`,
`user_confirmation`, and `stopped_or_failed`; all other categories carry
`null`. Its value is a bounded, server-owned reason such as `cao-processing`,
`user-action-required`, a failed runner, at-risk progress,
explicit-close work, or `system-reconciliation`. A scheduled or active CAO
supervision obligation takes precedence as `cao-processing`; an unresolved
system reconciliation with no live wake is explicitly abnormal rather than
being collapsed into generic CAO action. It contains no runtime diagnostic
text.

Each nested Work record and each `operator.work_items[]` compatibility record
contains only these allowlisted keys:
`display_label`, `history_reference`, `worker_label`, `work_title`,
`purpose_text`, `instruction_summary`, `instruction_text`, the compatible
`objective_summary` and `objective_text`, `latest_report_text`, `state`,
`attempt_state`, `progress_stage`, `trajectory`, `attention_owner`,
`next_boundary_summary`, `pending_supervisor_boundary`, `recovery_action`,
`recovery_waiting_since`, `recovery_notification_state`,
`cao_supervision_state`, `cao_supervision_updated_at`, `latest_report_kind`,
`latest_report_summary`, `latest_reported_at`,
`runtime_heartbeat_at`, `last_worker_activity_at`, `last_artifact_at`,
`status_request_state`, `status_requested_at`, `status_response_due_at`,
`status_responded_at`, `completion_contract`, `delivery_state`,
`runner_adapter`, `runner_model`,
`runner_reasoning_effort`, `runner_requested_model`,
`runner_effective_model`, `runner_requested_reasoning_effort`,
`runner_effective_reasoning_effort`, `runner_availability`, `runner_state`,
`runner_connection_state`,
`latest_cao_review_decision`, `requester_decision`, `closure_state`, `completed_at`,
`closure_summary`, `availability`, and the v1 compatibility aliases `stage`,
`next_observable_boundary`, and `latest_worker_report_summary`.
`display_label` is a stable ordinal label. `worker_label` is a bounded,
redacted operator label and falls back to a generic stable label when an
owner-private legacy identity cannot be proven; neither label is a database
identifier. `runtime_delivery` contains aggregate runtime and delivery counts
only and is a lower-level technical summary, not a source of Worker category
membership. Internal launch-failure classifications and scheduling timestamps
are not Dashboard fields. Ordinary target availability is reported separately
by the managed Worker catalog as `available` or `temporarily_unavailable`.

`attempt_state` is the protocol lifecycle state. `progress_stage` and
`next_boundary_summary` are the bounded, locator-redacted values from the
current Attempt's latest structured Worker report. They are not reconstructed
from a terminal or inferred from silence. `pending_supervisor_boundary` is a
separate boolean: it means an explicit Worker question, blocker, or completion
boundary awaits its admitted action, or an unresolved system-reconciliation
Boundary remains under operator attention. A Boundary-bearing notification
cannot be handled until that Boundary is disposed or superseded, so a handled
notification can no longer strand an open Boundary. The field must never
replace the Worker's declared next milestone. `latest_report_kind`,
`latest_report_summary`, and
`latest_reported_at` identify the most recent current-Attempt structured Worker
handoff and make an old report distinguishable from current activity. Raw
adapter output and terminal transcripts remain outside this contract.

Recovery and automatic-supervision visibility use five separate, allowlisted
Work fields:

- `recovery_action` is `dispose_continue_or_correct`,
  `reconcile_continue_same_thread`, `system_reconciliation`, or `null`
  when no supported open recovery Boundary is present;
- `recovery_waiting_since` is the bounded timestamp of the oldest unresolved
  Boundary represented by the current recovery state; and
- `recovery_notification_state` is the latest exact recovery notification's
  bounded Delivery state: `queued`, `leased`, `dispatched`, `delivered`,
  `acknowledged`, `handled`, `dead`, or `null` when unavailable;
- `cao_supervision_state` is `scheduled` when an exact live Delivery has been
  admitted to the same attached CAO conversation, `active` only while an
  unexpired reasoner turn owns the Boundary, `unscheduled` when the obligation
  has neither, or `null` when no CAO-owned Boundary exists; and
- `cao_supervision_updated_at` is the timestamp of that exact Delivery or
  reasoner-turn state.

The three `recovery_*` fields have matching `availability` entries. The two
`cao_supervision_*` fields are direct derived state and timestamp values; all
five pass the same enum, timestamp, and locator-redaction gates as the rest of
the v1 DTO. Notification state is delivery evidence, not Boundary lifecycle
authority. The Control Plane automatically creates a replacement wake for a
legacy handled/missing notification, for each actual expired or incomplete CAO
turn, and when a new authentic connection or wake runtime makes a definitively
dead internal wake actionable again. A provider-accepted wake is not replaced;
the Dispatcher matches its stable client-message identity and resumes its exact
`notLoaded` Desktop thread without submitting another message. If the provider
has consumed that item but the thread ends before MCP acquisition, the
Delivery remains `scheduled` through one durable observation interval and one
idempotent successor wake. Thus the Worker stays in `cao_processing` while
automatic recovery remains live. A conversation reconnect cannot reactivate a
semantically superseded predecessor beside that successor. It emits nothing
merely because a periodic scan saw unchanged state. Only a separately admitted
Boundary disposition or supersession clears the obligation.

`runtime_heartbeat_at`, `last_worker_activity_at`, and `last_artifact_at` are
independent durable clocks. `status_request_state`, `status_requested_at`,
`status_response_due_at`, and `status_responded_at` describe the latest explicit
CAO liveness request.
For a managed Worker, `runtime_heartbeat_at` is shown only when the heartbeat
belongs to the consumed launch-ticket generation explicitly bound to the
current Attempt. A heartbeat from an earlier headless process is unavailable,
even if its timestamp is recent.
The state is `pending`, `overdue`, or `responded`; a heartbeat does not count as
task activity, an artifact does not count as a status response, and no client
may collapse these fields into a single inferred “running” indicator.
If an explicit status deadline expires while the exact Assignment is still
provably `queued` and no Worker report, artifact, or current-generation
heartbeat exists, the Dispatcher converts that pre-dispatch stall into one
audited `runtime_dispatch_failed` recovery Boundary. A leased or dispatched
Assignment is never reinterpreted this way because its handoff outcome may be
in progress or unknown.

`completion_contract` and `delivery_state` are bounded Control Plane values,
not inferences from a completion label. `completion_required` Work remains
`delivery_missing` until a digest-bound artifact is registered; the Dashboard
therefore distinguishes a completion claim from an inspectable handoff.

Only `production` principals and WorkItems enter the six Worker arrays,
`recently_completed`, or their counts. `inactive_workers` represents stopped
or revoked production Worker inventory and may additionally contain explicitly
migrated history. It never contributes to the active Worker or current Work
counts. `acceptance-test`, `system`, and `unclassified` records are absent from
every operator array, count, compatibility alias, and history/event result.
Filtering and categorization happen in the Control Plane projection; Web,
text, and native clients render the supplied arrays without inspecting labels,
project names, state strings, timestamps, or metadata.

A managed Worker thread in either `archived` or `legacy_stopped` state is
excluded before Dashboard categorization. It appears in none of `working`,
`ready`, `cao_processing`, `user_confirmation`, `stopped_or_failed`, or
`inactive_workers`, contributes to no Worker or current-Work count, and cannot
be promoted by retained Work, Delivery, runtime, status, or close history.
Resume restores an archived logical thread to normal classification; Delete
keeps its retained audit history outside the operator Worker projection. A
`legacy_stopped` thread is non-resumable and remains outside the Dashboard
after conversation close or migration.

A production `managed_worker_thread` lifecycle event is nevertheless an
operator-visible refresh trigger. In particular, `managed_worker_thread.finished`
wakes an already-open Dashboard so it replaces a pre-Finish Worker card with a
fresh snapshot in which the archived thread is absent. The event envelope
contains no Worker identifier, and its production scope is resolved through
the retained thread, managed specification, and principal records. Missing or
non-production scope fails closed. This visibility is only a redraw signal; it
does not put an archived or legacy-stopped thread back into any Dashboard
category or remove an unrelated Worker that still needs attention.

`closure_state` has exactly three values: `open`, `awaiting-explicit-close`,
and `closed`. The Dashboard preserves a valid canonical `closure_state`; it
never derives `closed` from a terminal WorkItem state. For a legacy projection
row with no closure field, `completed` is rendered as
`awaiting-explicit-close`, while other states remain `open`. Closure evidence
does not decide active-card membership by itself: both a supervisor-settled
result awaiting later bookkeeping and a fully `closed` WorkItem are no longer
current. They do not appear in a Worker's `current_work_items` or the flat
compatibility alias. A successful supervisor-settled result appears in
`recently_completed` with its bounded `completed_at` timestamp even while later
requester-decision or close bookkeeping remains pending. Other durable
decision, close, and event history stays canonical but outside the recent
success list. A Worker with no later current Work is categorized from its own
current lifecycle (`ready` when reusable, `inactive_workers` when stopped or
revoked), never from old Work history.

`closure_summary` is the only per-WorkItem close-evidence field. Its
allowlisted, actionable values are requester decision
(`accepted`/`rejected`/`pending`), CAO review (`ok`/`needs-work`/`pending`), artifact preservation
(`preserved`/`pending`), cleanup (`verified`/`pending`/`unknown`), and optional
non-negative counts for unresolved deliveries/effects and active runtimes.
It contains no decision text, paths, cleanup targets, artifact locators,
payloads, evidence identifiers, tokens, or database identifiers.

The current canonical projection supplies `closure_state` and
`closure_summary` for every WorkItem. They are derived from durable requester
decision, review, close-receipt, artifact, cleanup, delivery, effect, and
scoped-runtime records. The `completed` → `awaiting-explicit-close` fallback
applies only when a legacy row has no closure field; it never infers a receipt.

The canonical projection supplies bounded, deterministic, redacted title and
business purpose and instruction text from the current CAO-authored task contract and the kind, timestamp,
summary, stage, and next boundary of the latest current-Attempt Worker MCP
report. Runner details are supplied only by
one matching `managed_worker_specs` row: its Worker principal and runtime must
match the current Attempt, and its CAO attachment and attachment generation
must match the owning WorkItem. The DTO exposes the adapter, requested and
effective model, requested and effective reasoning effort, plus an explicit
availability and spec state. `runner_model` and `runner_reasoning_effort` are
compatibility aliases for the effective values. The selector `default` is valid
for both model and effort and preserves the runtime connection label.

`runner_connection_state` is a separately bounded durable lifecycle label:
`enrolling`, `connected-idle`, `connected-busy`, `enrolled-reopenable`,
`stopped`, `failed`, `missing`, or `unavailable`. It is intentionally not a
PID, terminal, or process claim. In particular, `enrolled-reopenable` means a
previously verified Worker identity and native conversation can receive a
fresh, fenced App Server/MCP launch; it does not imply an idle OS process is
being retained.

Missing, duplicate, attachment-mismatched, malformed, unsupported, stopped,
or revoked specs fail closed: the runner detail fields are unavailable and
`runner_state` records the bounded reason (`unsupported`, `mismatched`,
`invalid`, `stopped`, `revoked`, or `unavailable`). A Worker with a
managed-capable runtime but no spec is therefore displayed as
`runner_availability: unavailable`, `runner_state: unavailable`; no field is
guessed from runtime metadata, native sessions, messages, event payloads, or
identifiers. The projection redacts credential-like values, paths, URIs, and
internal-ID labels before the versioned DTO is built.

## Snapshot and cursor contract

The snapshot contains the authority mode and generation, a durable cursor, and
a deterministic digest over the complete response payload.  A cursor is
versioned and bound to the authority generation and durable event sequence.
Its integrity value detects accidental corruption; it is not an authentication
credential and remains protected by the dashboard principal boundary.

Clients fetch a snapshot, retain its cursor, then request history or open an
SSE stream using `Last-Event-ID`.  Each emitted `dashboard-update` carries the
next cursor.  Reconnecting with that cursor replays only later durable events,
without duplicates.

Event replay reads the authority generation, retained sequence bounds and a
bounded page of production event envelopes in one fresh SQLite transaction.
It never reconstructs Work, runs projection integrity audits or loads event
payloads. An index on immutable event scope and sequence lets replay skip
hidden history directly; when no visible events remain, the replay barrier
advances to that transaction's last durable sequence. Concurrent commits are
observed by the next read, including authority-generation resynchronization.

Live snapshots read Worker inventory, only production Work belonging to visible
Workers, runtime aggregates and the cursor in one fresh SQLite transaction.
They reuse the canonical Work and close-proof builders without reconstructing
hidden or archived Workers' Work or running a whole-database integrity audit.
Zero visible Workers is a normal empty snapshot and does not require an active
CAO conversation or Worker runtime. Services remain supervised independently
of conversation activity and browser presence.

The snapshot's diagnostic projection explicitly reports
`integrity_check: "not-performed"` and `healthy: null`; this visibility read is
not a health certification. Invalid authority is still reported as unhealthy.
Readiness and explicit verification retain the complete canonical projection,
database integrity checks and all existing invariant checks. Indexed Attempt
activity, artifact and causation lookups avoid scanning
all message history separately for each Work. These indexes are installed for
both new databases and upgrades without changing retained evidence or the
operator DTO. Regression checks bound SQLite execution work independently of
machine timing and prove that replay cannot read private event columns.

## Resynchronization

If an authority generation changes, a cursor is older than retained history,
or it is ahead of the durable log, the history endpoint returns HTTP 409 with
`status: "resync-required"`.  The stream emits the same value as a
`resync-required` SSE event and immediately closes.  The client must discard
its cursor and fetch a new snapshot.

SSE heartbeat frames are comments only (`: heartbeat`); they do not advance a
cursor, represent a state transition, fetch a snapshot, or redraw the
Dashboard. Clients may request a bounded stream
with `limit` for controlled reconnects or verification; an omitted limit keeps
the stream open.

Within one Control Plane process, a successful database commit wakes waiting
dashboard streams immediately. The stream otherwise waits for the heartbeat
period, then performs one durable recovery scan before emitting a heartbeat.
When a viewer disconnects during a commit wait, the stream sets its own
cancellation flag and wakes the condition without advancing the commit
generation. Other viewers keep their original deadlines and receive no
extra event. Closing a viewer therefore does not require a write or a heartbeat.
This bounded recovery scan is intentionally retained for another process that
commits to the same SQLite database: process-local notifications do not make a
cross-process delivery guarantee. No worker runtime, terminal, or screen is
inspected by this mechanism.

Report visibility verifies captured-output receipt membership using an independent
set lookup. Receipt-table reads must not become correlated full scans per Work:
that multiplies snapshot cost with retained output history. The query-plan
regression in `test_projection.py` preserves this bound without weakening the
receipt requirement or changing the latest-report ordering.

### Roadmap geometry and contribution checks

検証済みの単一案件の計画を `cao_control_plane.roadmap_metrics.project_roadmap(plan)`
に渡す。案件をまたいで同名の点を結合しない。呼出側が合意時だけ
`initial_unit(plan)` を求めて保持する。倍率が未定なら X は未定のまま、
比率は重みが揃った場合に限り計算できる。視点や画面幅は計算に使わない。

再接続後に `cao_project_goal_map` で対象製品を指定し、現在の公開可能な
`roadmap` と通常配信の同じ製品の `operator.goal_maps[].roadmap` を照合する。
ゴールの公開 ID は `steps[].goal` と `shared_goals[].display_ref` に対応する。
担当と役割は該当条件の `links`、成果の経路は地図の `edges` で確認する。

Futura の条件がすべて met でも、実際の利用結果を未確認ならゴールと
その最終条件に紐づくタスクの `status` は `verify_outcome` のまま配信する。
どちらも達成分に加えない。これは必須タスクをすべて確認した後に終点の
確認が残る場合の `confirmation_pending` とは別の状態である。利用結果を
Futura に記録したら、計画の参照版を更新して保存し、再読する。古い計画、
公開できない入力、許可されていない状態の地図は配信しない。

1. 終点から requires と各 (target, group) の選択済み代替を逆にたどる。
   必須集合内のタスク ID ごとに一度だけ、主所属ゴールの評点 y と自身の評点 z で
   暫定重み w = √(1 + y² + z²) を求める。終点直属は従来通り y=0。
   終点の計算後の Y を直属タスクに再入力しない。
   定数 1 は構造上の一単位で、評価済みの (0,0) にも重み 1 がある。
   未評価や必須の代替群の選択未確定では集計を null にする。
2. 初期倍率は 100 / 初期重み合計。残距離 R は倍率 × 未達重み合計。
   進捗率は 100 × met の重み合計 / 現在の全重み。unverified は未達に含む。
   available は必須で未達かつ直接前提が確認済みの点。実行可能なタスクの
   preview はその重みを分子側に一度足した予測で、実績は変更しない。
   タスクが尽きても終点未確認なら confirmation_pending を確認し、
   残距離と率は null、最後のタスクの予測も null とする。途中の率を丸めて
   100% と表示しない。検証済みの終点 met だけが原点、残り 0、100% を確定する。
3. 未達必須タスクの寄与ベクトルは固定倍率 u × (1,y,z)。
   その長さ `contribution_distance` は uw、対象外・未確定は null。
   残るタスク n 件の Y 寄与合計と、未達必須下位ゴールの既知の必要性に
   u を掛けた最大値の大きい方を H とする。Z 寄与合計を W とする。
   共有前提だけのゴールも高さに含める。高さのためにタスクを加算しない。
   L=√((nu)²+H²+W²) とし、L が R を超えた場合だけ係数
   `yz_scale` を k=R/L、それ以外は k=1 とする。通常の H=Σuy では
   三角不等式により L≤R なので従来の配置と一致する。
4. 終点は Yg=kH、Zg=kW、Xg=√(R²−Yg²−Zg²)。k<1 では等価な
   Xg=knu を使う。常に Xg≥knu>0。計算は倍率を掛ける前の単位で行う。
   タスクの Y,Z は kuy,kuz。下位ゴールの Y は ku × 必要性、Z は 0。
   非負の各評点は対応する幅以下なので、同点・大小・主所属の対応を保ち
   必要な全点が収まる。評価済み 0 と未評価の null は区別する。
   確認の都度、元の計画から一度だけ全点共通の k を求める。投影や個別点で
   調整しない。元の評点、根拠、固定倍率 u、寄与距離、進捗、予測は変えない。
   例として u=10、n=3、R=50、Σuy=W=20 で共有前提だけの C の必要性が
   100 なら H=1000、k=50/√1001300。終点は k × (30,1000,20)、
   C の Y は 1000k。必要性 1 なら従来どおり Y=10。
   確認後に残るタスクが評点 (0,0) の 1 件で、未達 A の必要性が 2 なら
   R=10、H=20、W=0、k=1/√5。終点は (10k,20k,0)、A の Y は 20k。
   A の確認後は k=1 に戻り、タスクの寄与 10 は変わらない。
5. 原点から終点までの X 幅 Xg を、未達の全枝の最大深さ D に
   1 を足した区間数で割る。終点を深さ 0 とし、結果から前提へ逆順に、
   各点の深さ d を未達の直接の接続先の最大深さ + 1 とする。未達の接続先が
   ない終点以外の点は深さ 1、確認済みは原点として深さの計算から外す。
   X = Xg × (D+1−d)/(D+1) により、未達同士の全直接辺で前提が左に来る。
   例えば共有前提から選外の b、B を経て終点へ至る 3 辺で D=3 のとき、
   X は Xg/4、Xg/2、3Xg/4、Xg。選外や補助の枝も配置には含むため、長い枝を
   加えると間隔は変わり得る。倍率、残距離、進捗率、予測の集計対象は変わらない。
   この配置は順序を表す。各点の X 差を達成時の寄与量には使えない。
6. distance は配置点の原点からの三次元ノルム、remaining_x は Xg−X。
   辺の length は両端の座標差のノルム。選んだ連続辺を順に
   `path_length(edges)` に渡すとその総和を返す。未知の長さがあれば null。

計算を追うときは `roadmap_metrics.py` の `project_roadmap` から始める。
`_Progress` は確認済みと未達の重みを集計し、`preview` は候補一件の重みを
仮に加えた率だけを返す。`_Graph.endpoint` と `positions` は実績から座標を求める。
倍率が未確定でも重みが揃えば予測率は計算できる。この場合、座標は未確定で
`current.next` は空になる。検査は `tests/test_roadmap_metrics.py` の
`test_preview_without_positions_and_detached_recalculation` で再現できる。

確認ごとに同じ計画の最新の状態から再計算する。`current.met` は補助を含む
確認済み ID の一覧で、その全体を現在地 (0,0,0) とする。元の評価と根拠は保持する。
`current.next` は直接前提を満たし、正の X が確定した必須の候補 ID 一覧で、
並びは優先順位を表さない。最終確認だけが残る場合は `confirmation_pending` と
`available` を確認する。距離が未確定なら架空の次の座標を作らない。

各辺は元の関係を保持する。次の経路には `route_state` が `from_current`
（確認済みの前提から未達の結果へ）または `remaining`（未達同士）の必須辺を使う。
前者の長さは原点から結果までの距離で、他の前提が未達なら結果はまだ選べない。
達成済みを到着先とする辺は補助や達成同士を含めて `history` とし、
他の補助・選外等は `inactive`、X 未確定の必須辺は `pending` とする。
`length` は再計算後の点間距離であり、過去の移動量ではない。
例えば A の確認で B が開くとき、並列の C から A への補助辺は履歴に残る。
A→B は現在地からの経路になり、B も確認すると履歴に移る。
B と C の合流先は両方の確認まで次の候補にならない。

配信では入力の `input_y,input_z`、採点用の `score_y,score_z`、根拠 reason と
座標 `x,y,z` を分けて保持する。計画の再計算には元の入力を使う。
XY と XZ は同一の点の (x,y) と (x,z) を同一倍率で使う。
直属タスクと下位ゴールが XY で一致しても XZ の高さが異なる場合がある。
点をずらさず選択候補を区別する。選外の z=100 は u=10、k=1 で Z=1000 にもなるため、
必要な点の箱と選外を含む全表示範囲は区別する。未確定の軸は描画で 0 にしない。

匿名例で重みが共有 1、並列 3 と 1、保存倍率 10 なら R=50。
評点 (0,0),(2,2),(0,0) の終点は (√1700,20,20)。深さ 2、最大深さ 3 の
重み 3 の点は (√1700/2,20,20)、点距離 35、寄与 30、X 差 √1700/2、
所属先経由の経路長 45。点距離の合計を残距離に使うと二重計上になる。
共有を二回数えると誤って 60、最長経路だけなら 40 になる。共有確認後は
R=40、20%。重み 3 の確認後は R=10、80%。別の初期化で倍率を 100/5=20
と固定した場合、重み 1 の要件追加で R は初期 100 から 120 に伸びる。
再正規化すると増加が消える。暫定式は Y と Z を対称に扱うため (3,4) と
(4,3) が同点になり、(0,0) のタスク分割でも合計が変わる。タスクの粒度を
揃えて使い、時間や成功確率と解釈しない。

匿名の再検査はリポジトリ直下で
`PYTHONPATH=src python3.12 -B -m pytest --noconftest -p no:cacheprovider tests/test_roadmap_metrics.py`
を実行する。正式な判定・計画の保存から再接続後の監督照会と通常配信までは
`PYTHONPATH=src pytest -p no:cacheprovider -s tests/test_roadmap_delivery.py`
で照合する。画面描画は別途確認する。
