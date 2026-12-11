# tg-mcp: рабочие примеры

это сценарии для адаптации под конкретную задачу. placeholders обозначены угловыми скобками; не вызывайте инструменты с ними буквально. сначала проверьте аккаунт через `tg_auth_status`. точные имена инструментов и поля сверяйте с подключённым сервером.

## найти человека и поднять нужный фрагмент

запрос владельца: «найди, что мы отправляли этому человеку про установку».

1. `tg_search_contacts(query="<имя или username>", limit=5)`; для известного handle: `tg_resolve_username(username="<handle>")`.
2. проверьте id и username получателя; при необходимости прочитайте `tg_get_group_info(group="<peer>")`. совпадение имени недостаточно. для существующей переписки допустим ограниченный `tg_get_my_dialogs(limit=50, dialog_type="user")`.
3. `tg_search_messages(group="<peer>", query="установка", limit=20, date_from="2026-09-01", date_to="2026-10-18")`. даты здесь для примера, используйте период задачи.
4. поднимите ближайший контекст нужного попадания: `tg_get_messages(group="<peer>", limit=10, offset_id=<message_id + 1>)`.
5. верните факты с peer id, message id и датой; остановитесь, когда найден нужный материал. следующий поиск нужен только для оставшегося конкретного пробела.

для периода используйте `tg_get_messages_since(group="<peer>", cutoff_iso="<начало периода>", limit=50)`: явный лимит обязателен для ограниченной задачи, так как default `limit=0` допускает большой объём. если лимит достигнут, пометьте покрытие как неполное и продолжайте пагинацию только когда это нужно запросу.

`tg_get_messages`, `tg_get_messages_since` и `tg_get_full_message` возвращают `own_reactions` с исходными emoji аккаунта READ, `own_custom_emoji_ids` и `reactions_summary` с количеством и признаком `chosen` по каждой реакции. `reactions_complete=true` и пустой список означают, что в снимке своих реакций этого типа нет. При `reactions_complete=false` поля своих реакций и `chosen` равны `null`.

numeric peer из подтверждённого ответа устойчивее имени. если отдельный инструмент не разрешает numeric id, попробуйте известный username, сначала сверив, что он разрешается в тот же id. пустая выдача без проверки peer не доказывает отсутствия переписки.

## отправить конкретный текст и получить receipt

запрос владельца: «отправь этому человеку согласованный текст». это полномочие на точные target и payload; при неоднозначности сначала уточните недостающий объект.

1. проверьте actions identity и `tg_get_actions_policy`: разрешённый target, лимиты, обязательные защиты. backend не читает мысли владельца и не устанавливает полномочия агента.
2. прочитайте `tg_get_messages(group="<peer>", limit=5)` и сохраните максимальный id как watermark. сохраните финальный payload без дальнейшего редактирования.
3. `tg_send_message(group="<allowlisted peer>", message_text="<точный текст>", dry_run=true)`.
4. проверьте preview, сохраните `approval_code`, `action_hash`, `approval_execute_after_ts` и `confirmation_text_required`. дождитесь указанного времени до выполнения.
5. тот же запрос с `dry_run=false, confirm=true, confirmation_text="<точная настроенная фраза>", approval_code="<код из preview>"`.
6. `tg_get_messages(group="<peer>", limit=20, min_id=<watermark>)`. найдите новое сообщение с байт-точным текстом, ожидаемым sender id и временем отправки. если пришло 20 сообщений и нужное ещё не найдено, проверьте покрытие диапазона.
7. сохраните `target_id`, `account_id`, исходный watermark, новый `message_id`, `action_hash` и результат точного сравнения.

успешные `tg_send_message` и `tg_send_file` возвращают `message_id` нового сообщения. по нему read-back точнее поиска по watermark: `tg_get_full_message(group="<peer>", message_id=<message_id>)`. `success=true` подтверждает результат вызова; `delivery_verified` по-прежнему требует независимого read-back. ответ `delivery_receipt_unavailable` значит, что telegram не вернул id, а сообщение могло уйти: до любого повтора сверьте историю через read. положительный `reply_to_message_id` отправляет сообщение реплаем и входит в action hash, поэтому dry-run и confirm передают одно и то же значение. при таймауте, `outcome_unknown`, недоступном sender id или нескольких неразличимых совпадениях сохраните неопределённость и проверьте фактическую историю. не дублируйте отправку автоматически. `force_resend=true` нужен только для намеренного повтора внутри текущих полномочий.

когда native actions не виден, разрешён fallback `scripts/tg_action_bridge.py`: он обращается к тому же action mcp. сначала проверьте `tools`, auth и policy. `write-call` делает dry-run, ждёт заданный интервал и выполняет действие; запускайте его только после проверки точной области полномочий. в этой версии `auto` берёт задержку из окружения bridge, а не из preview: wrapper может скрыть свои env. передавайте проверенные по policy `--approval-wait-sec` и `--confirmation-text` явно либо используйте отдельные `call` для dry-run и confirm после `approval_execute_after_ts`. проверяйте `preview.success` и `execution.success`: exit code bridge сам по себе не доказывает успешную отправку. конфигурация по умолчанию: codex `~/.codex/config.toml`; другой клиент не получает поддержку автоматически. если подходящей конфигурации нет, используйте свой mcp-клиент, сохранив те же проверки. прямой telethon write запрещён.

## написать от лица алексея

запрос: «ответь ей в личке, она просила инвайт». текст пишется от первого лица алексея по навыку [tg-assistant-voice](../skills/tg-assistant-voice/SKILL.md), без представлений и подписей.

1. `tg_get_messages(group="<peer>", limit=30)`. по последним 20-30 сообщениям определите «ты» или «вы», язык, длину реплик и дату последнего обмена по europe/amsterdam.
2. найдите саму просьбу и проверьте, что она ещё открыта: после неё нет ссылки, файла или ответа алексея.
3. соберите текст: строчными, 1-3 строки, без длинного тире, без повторного приветствия, если сегодня уже писали.
4. время созвона предлагайте не раньше 11:00 по europe/amsterdam.
5. если отправка поручена, используйте сценарий [отправить конкретный текст и получить receipt](#отправить-конкретный-текст-и-получить-receipt). иначе верните черновик одним plain-text блоком.

сегодня уже переписывались, собеседник просит инвайт:

```text
держи: <ссылка на инвайт>
если не пустит, напиши
```

первое сообщение за день, собеседник на «ты» и зовёт созвониться в 9:

```text
привет, в 9 не успею. давай в 11:30 по амстердаму или после 15?
```

алексей поручил отправить файл после встречи:

```text
скинул бриф по пилоту, там вопросы к четвергу
```

собеседник просит скидку. деньги решает алексей, поэтому агент ничего не отвечает и отправляет ему вопрос с черновиком:

```sh
tg-publish-material --kind other --title 'скидка для <кого>' \
  --summary 'просит 20% на пилот. черновик ответа: <текст>. согласовать?'
```

типичные ошибки: представление от имени помощника в первой строке, подпись внизу, заглавные буквы, длинные тире, второе «привет» за день, «надеюсь, это поможет», созвон в 9 утра по амстердаму. для ручного копирования весь текст отдаётся одним plain-text блоком с буквальными номерами и ссылками, api parse mode предполагать нельзя.

## опубликовать материал в «задачи и брифы»

готовую для алексея презентацию, бриф к звонку, кп, pdf или отчёт публикуйте в его приватный канал «задачи и брифы» командой `tg-publish-material` (обёртка над `scripts/publish_material.py`). пост уходит с аккаунта алексея через action mcp. read mcp затем сверяет автора, реплай и sha-256 скачанного обратно файла, а реестр запоминает материал вместе с тредом. поэтому реплай алексея на пост вернётся в этот тред.

```sh
tg-publish-material --title 'как у меня настроен ai' --kind presentation \
  --summary 'колода к созвону: pdf для чтения, html для показа' \
  --file <папка колоды>/deck.pdf --file <папка колоды>/deck.html \
  --task-key <KEY-1> --publish-key <KEY-1>-deck-v1
```

- `--kind` принимает `presentation`, `brief`, `proposal`, `pdf`, `report` и `other`.
- `--file` повторяется для каждого файла. первый файл несёт заголовок и summary, остальные уходят реплаями к нему с именем файла в подписи. файл должен быть обычным и не больше 20 мб, отправляется документом.
- заголовок и summary вместе с разделителем занимают до 924 кодовых единиц UTF-16. ещё 26 уходит на служебную строку `ref <20 hex>`, по которой диспетчер узнаёт свои посты. при ошибке `material_caption_too_long` вынесите подробности в файл.
- `--source-thread` по умолчанию берётся из `BB_THREAD_ID`, `--workspace` из текущего каталога. запускайте из рабочего каталога задачи или передайте его явно.
- `--dry-run` проверяет аргументы и файлы локально, telegram не трогает.
- вопрос алексею без файла: `--kind other --title '<тема>' --summary '<вопрос или черновик>'`.
- при установке задайте `TG_EVENT_ACCOUNT_ID` и `TG_MATERIALS_CHANNEL_ID` в окружении публикатора и диспетчера. `--channel` проверяет совпадение с заданным каналом.

команда ждёт окно одобрения actions (`approval_execute_after_ts`, обычно около 30 секунд). для дополнительных файлов окно открывается после проверки первого поста. пример квитанции:

```json
{"success": true, "chat_id": <канал>, "material_id": "<id>", "publish_key": "<ключ>", "root_message_id": 412, "message_ids": [412, 413], "revision": 1, "already_published": false}
```

после обрыва или ошибки `publication_outcome_unknown` повторите ту же команду с тем же `--publish-key`. публикатор найдёт уже отправленную часть по строке `ref` и второй раз её не пошлёт. без `--publish-key` ключом становится отпечаток метаданных, так что повтор с теми же файлами тоже не дублирует пост. если ключ уже занят другим содержимым, придёт `publish_key_already_bound_to_different_material`: для новой версии возьмите новый ключ или опубликуйте её реплаем, как в следующем разделе. `--force` создаёт отдельную публикацию и печатает новый ключ в stderr. ошибка `materials_channel_missing_from_actions_allowlist` означает, что канала нет в allowlist action mcp. его добавляют при установке, агент allowlist не расширяет.

## реплай алексея на материал

диспетчер `scripts/telegram_event_dispatcher.py` (launchagent `ai.hahunov.tg-event-dispatcher`) получает от read mcp событие `channel_owner_reply` и ищет пост в реестре, поднимаясь по цепочке реплаев. дальше маршрут зависит от материала:

- презентацию (или материал с `deck.html` или `.pptx`, если реплай про слайды) правит новая сессия opus 5.5 max с `nevel-slides-mono` или `nevel-slides` и deslop;
- отчёт (`report`) уходит в исходный тред, если тот открыт, иначе в новую сессию sol;
- остальное уходит в исходный тред через `bb thread tell`, если он активен в том же проекте bb, иначе в новую сессию opus;
- посты вне реестра, например старые брифы других рутин, диспетчер пропускает, их обрабатывают прежние обработчики.

сессия получает текст реплая, данные материала (`artifact_paths`, `workspace_dir`, `material_id`, `revision`) и готовую команду:

```sh
tg-publish-material --title '<title>' --kind presentation --workspace <workspace_dir> \
  --reply-to <id реплая алексея> --parent-material-id <material_id> \
  --publish-key tg-reply-<id реплая алексея> --task-key <KEY-1>
```

к ней добавьте `--summary` с описанием правки, `--file` для каждого готового файла (у презентации это `deck.pdf` и `deck.html`) и `--source-thread "$BB_THREAD_ID"`. обновление уходит реплаем на сообщение алексея, `revision` растёт на единицу. правьте только то, о чём просит реплай.

## 👾 в личке

алексей ставит 👾 на входящее или своё сообщение в личке, и это его поручение разобрать задачу из переписки и выполнить её. read mcp подтверждает реакцию точным чтением: в полном ответе у 👾 должен быть `chosen_order`, а дата реакции алексея берётся из ответа или самого обновления. на `recent_reactions.my` опираться нельзя, он бывает `false` и у собственной реакции. диспетчер резервирует `event_key` и запускает одну сессию gpt-6.2-sol (fast). повтор события и рестарт второй сессии не дают.

сессия получает отмеченное сообщение и переписку за 72 часа до него в json: автор, направление `in` или `out`, время по europe/amsterdam, текст. длинная переписка лежит в файле с правами 0600, путь к нему есть в промпте. порядок работы:

1. проверьте, что просьба актуальна и не выполнена, включая сообщения после отметки;
2. прочитайте последние 20-30 сообщений для регистра и пишите по навыку голоса;
3. отправляйте только в эту личку, через tgmcp-actions и с обычными проверками;
4. деньги, договоры, пароли, необратимые действия, чат вне allowlist или неясная просьба означают остановку: вопрос или черновик уходит алексею через `tg-publish-material --kind other`;
5. итог запишите в треде bb.

## события telegram без опроса: tg_get_events

read mcp с `TG_RECEIVE_UPDATES=1` получает push-обновления в том же процессе и той же сессии, что и обычные вызовы. отдельной сессии и второго подключения с тем же auth key нет. нужные переменные: `TG_EVENT_ACCOUNT_ID`, `TG_EVENT_WATCH_CHATS` (канал материалов) и `TG_EVENT_SOCKET` в каталоге с правами 0700 ([подробности](EVENT_RECEIVER.md)).

```text
tg_get_events(after_seq=0, limit=20, timeout_seconds=0)
tg_get_events(after_seq=<next_cursor>, limit=20, timeout_seconds=30)
```

первый вызов читает то, что уже лежит в журнале, второй ждёт новое до 30 секунд (максимум 50). в ответе приходят `receiver_ready`, `stream_id`, `events`, `next_cursor`, `oldest_seq` и `latest_seq`. поля событий:

- `owner_reaction`: `chat_id`, `message_id`, `reactor_id`, `emoji`, `outgoing`, `message_date`, `message_text`, `reaction_date`, `event_key`, `seq`;
- `channel_owner_reply`: `chat_id`, `message_id`, `sender_id` (в канале бывает `null`), `outgoing`, `reply_to_message_id`, `date`, `text`, `has_media`, `media_type`, `event_key`, `seq`.

`(stream_id, next_cursor)` сохраняйте после обработки. при новом `stream_id` используйте курсор нового потока. при `cursor_expired` продолжайте с `oldest_seq - 1`, чтобы дочитать сохранившиеся события. внешние действия делайте идемпотентными по `event_key`. во время переподключения приходит `receiver_ready=false`. реакции и реплаи в канале разбирает диспетчер.

## отправить jpg документом без сжатия

когда получатель просит исходный jpg документом, используйте
`tg_send_file(..., force_document=true)`. обычная отправка изображения может
стать telegram photo; zip добавляет получателю отдельный шаг распаковки.
`force_document` входит в action hash: код одобрения для обычной отправки
не подтверждает режим document. прежний режим по умолчанию и его hashes сохранены.

если текущий клиент кеширует старую schema без этого поля, используйте тот же
настроенный action mcp через свежий bridge-процесс:

```sh
python3 scripts/tg_action_bridge.py write-call tg_send_file --args-file /private/document.json
```

в json: точный `group`, `file_path`, `caption` и `"force_document": true`.
владелец должен уже поручить эту передачу. все account/allowlist/process guards,
dry-run, одноразовый код и точное подтверждение остаются обязательными.
проверьте `MessageMediaDocument`, `image/jpeg`, исходные имя и размер, затем
скачайте документ через read mcp и сравните sha256 с исходником. один preview
или `success=true` не доказывают сохранение байтов.

## понять голосовое или скачать документ

запрос владельца: «возьми голосовое из этого сообщения и сделай конспект».

1. проверьте источник через `tg_get_messages`: сохраните peer id, message id, дату, `has_media`, mime/name/size. пустой text при наличии медиа не означает отсутствия содержания; mime сам по себе не доказывает, что это voice note.
2. `tg_download_media(group="<peer>", message_id=<id>, output_dir="<приватная папка>")`; проверьте существование возвращённого файла, тип и ненулевой размер.
3. используйте уже установленный в этой среде локальный распознаватель. если у владельца есть `stt-transcribe`, пример: `stt-transcribe <media-file> --lang ru`. это внешняя зависимость, репозиторий её не устанавливает.
4. сохраните transcript рядом с приватным source receipt; конспект привяжите к message id и таймкодам, если они получены. имена и неясные слова пометьте как неопределённые.
5. верните `transcribed`, `cached` или `media_unprocessed` с путём/причиной. при `media_unprocessed` уточните стадию: ещё не скачано, недоступно или скачано без распознавания. не называйте такой материал прослушанным.

нет stt: сообщите одну недостающую зависимость и продолжите доступную текстовую часть. не запускайте параллельные расшифровки одного файла, не скачивайте модель и не загружайте запись во внешнее облако без отдельного решения. готовый transcript из чата можно использовать с пометкой его происхождения.

для pdf/фото первые два шага те же; дальше нужен соответствующий локальный reader. dm download использует exact id и fallback до 500 последних сообщений того же peer. ошибка скачивания старого сообщения не доказывает потери файла; [детали](DM_MEDIA_DOWNLOAD_FALLBACK.md).

## выбрать кнопку в боте

прочитайте актуальный `buttons` через `tg_get_messages`; проверьте `is_callback`, текст, `row`/`col` и message id. `tg_click_inline_button` выполняет inline callback с обычными dry-run/approval/confirm gates. после вызова прочитайте новый экран бота: timeout callback может сопровождаться уже выполненным действием.

url, web-app и reply-keyboard не являются поддерживаемыми callback-кнопками. для явно заданной последовательности в одном разрешённом диалоге есть `tg_run_bot_steps`: `send_message`, `click_button`, `wait`. после частичного результата сначала установите, на каком шаге находится бот; всю цепочку не повторяйте автоматически. покупка или выдача доступа требуют соответствующих полномочий независимо от формы кнопки.


## Owner-approved deal automation

Use `tg_get_deal_dialogs_page` for folders `0` and `1`. Each first page
returns pinned peers separately. Preserve `next_cursor` through filtered or
empty pages. Pass the configured numeric owner account on every read. Telegram
can reorder active chats during a sweep. Restart at both folder heads for the
next sweep and reread watched message IDs with `tg_get_deal_messages_by_id`.
Treat a read error or a flood wait as incomplete coverage and keep the cursor.

Use `tg_send_deal_direct_message` from the guarded Actions process for one exact
human DM or private document. Set `TG_ACTIONS_DEAL_FILE_ROOT` to a directory
owned by the Actions user with mode `0700`. Stage a mode `0600` regular file
under that directory and pass its SHA-256. Run the exact request with
`dry_run=true`. After the caller records the owner's approval for that
request, use the provider code only after its minimum age and before expiry.
Keep the same operation ID, recipient, reply ID, text and file digest.

`deal-deliveries.sqlite3` next to the approval file holds reservations and
message IDs. Keep this journal across process restarts and upgrades. If a
response is lost, check `tg_get_deal_delivery` and the message by exact ID.
For documents, `tg_get_deal_document_digest` checks the delivered bytes. An
unresolved reservation needs evidence of the outcome before another send.
Keep the strict allowlist and write guards enabled. Use a separate configured
Actions session or the Actions copy profile if the direct session is locked.

For publishing grants, `tg_get_deal_channel_publisher_state` reads the actor
and target in the exact broadcast channel. Bind `expected_effective_flags`
and `expected_state_hash` in the preview and apply. Check the effective flags
after the RPC. The publisher operation is scoped to the supported posting
role and any expressly approved, supported platform flags.
