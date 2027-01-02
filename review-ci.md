# Python依存とPRの自動試験

日次処理のPython 3.11・Linux環境向けに、実行時の依存を
requirements.txtでバージョンと配布物のハッシュに固定する。
初回は2027年1月2日に成功した日次実行のバージョンを基準にした。
試験専用の依存はrequirements-test.txtに分け、実行時の依存と
同じバージョンを使う。Streamlit版と日次処理はrequirements.txtを使う。

リポジトリ直下で次を実行する。

~~~bash
python -m pip install --require-hashes -r requirements.txt -r requirements-test.txt
python -m pytest -q tests
cd web
npm ci
npm test
VERCEL_ENV=test npm run build
~~~

依存の更新担当はリポジトリ管理者とする。.inファイルを変更し、
uvで実行時、試験用の順にロックを再生成する。特定のパッケージを
更新するときは対応するコマンドに --upgrade-package PACKAGE を加える。
バージョンとハッシュの差分を確認し、PRで試験を実行する。

~~~bash
uv pip compile requirements.in --python-version 3.11 --python-platform x86_64-unknown-linux-gnu --generate-hashes -o requirements.txt
uv pip compile requirements-test.in --python-version 3.11 --python-platform x86_64-unknown-linux-gnu --generate-hashes -o requirements-test.txt
~~~

ロックはGitHub ActionsのLinux環境向け。別の環境を使う場合は
その環境でロックを生成して試験する。ソース配布しかない依存の
インストールではビルドツールと隔離されたビルド依存が必要になる。

CIはPRとmainの関連コード変更でPython・Webの試験を実行する。
本番の秘密値は使用しない。失敗したPRの統合を止めるには、
mainのルールでCIのpythonとwebを必須チェックに設定する。
Vercel側の本番反映条件も切替前に確認する。

Streamlitのローカル認証設定とsecretsはGitの追跡対象から外す。
実際の秘密値を過去にコミットしていた場合は、失効と履歴への対応を
別途判断する。今回削除する追跡済み設定の値は空だった。
