# 3-6 米国上場銘柄マスター

[Nasdaq Trader](https://www.nasdaqtrader.com/trader.aspx?id=symboldirdefs) の
[nasdaqtraded.txt](https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt)
を月初の最初の成功時に取り込む。掲載範囲に限る。全米国証券や全IPOの網羅は保証しない。
本番ビルドでも当月分の有無を確認する。独立した /api/listings は毎日08:17 UTCの設定で
未更新なら再試行する。成功済みの月は保存版を確認して終了する。時刻は実行基盤により前後する。
本人用ストアの market/us/listings-v1.json.gz にだけ保存する。公開Git・配信ファイルには含めない。
外部へ個人の登録銘柄や認証情報を送らない。公開再配布には別途利用条件の確認が必要。

- loadListings() の data.rows は正規化した記号をキーとし、原表記、取引所、種別、初回観測日、名称の照合用ハッシュを持つ。
  普通株・ADR・ETF・その他・不明の区分はETF等のフラグと名称から推定する。
  quote は記号形式と種別による後続処理の候補フラグ。取得可能性を保証しない。
- [SECの補助データ](https://www.sec.gov/search-filings/edgar-search-assistance/accessing-edgar-data)
  は本番の MM_SEC_CONTACT に送信可能な連絡先を明示設定した場合だけ照合する。SEC障害時は本体を継続する。
  CIKは発行体の識別用。銘柄単位の同一性は確定できない。
- 初期一覧を一斉に新規とせず、以後の追加、復帰、一時欠落、属性変更を changes に記録する。
  欠落は次の月次観測でも不在なら廃止候補。同一種別の一意なCIKまたは同一名称は記号変更の候補として残す。
  追加はIPO確定を意味しない。保有や登録の自動変更は行わない。
- 作成日が7日超前、未来、前回以前、列・末尾・重複の異常、件数不足、主要区分の1割超減少、
  前回からの1割超の銘柄消失時は更新を停止する。条件付き保存の競合は上書きしない。
  初期下限は全体7000、Nasdaq 2000、NYSE 1200、ETF 1000、普通株2000。
- 本番ビルドの US directory verified とCronの成功を確認する。pending または503が続く場合は
  元ファイルの形式・基準日・取引所別件数とBlobの読書きを点検する。前版を消さずに原因を修正する。
  検証は web で npm test。日次順位への採用は3-7以降に分ける。
