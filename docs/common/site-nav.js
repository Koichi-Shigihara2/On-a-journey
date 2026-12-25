/* ──────────────────────────────────────────────────────────
 * On a Journey · 統一ナビゲーション挿入
 * 各ページの <header> 内の `.nav-links` または `[data-site-nav]`
 * を見つけて、共通ナビに置き換える。
 * ナビ項目と HOME のカードの正本は LAYERS（8層の並び）だけ（他のファイルに項目を書かない）。
 * HOME のカードは `[data-site-cards]` の中に描く。
 * ツール内のサブページへのリンクは `[data-sub-nav]`（置換の対象外）に置く。
 *
 * 公開: window.SiteNav.LAYERS・ITEMS（項目）・window.SiteNav.apply()（置換の再実行。
 *       ヘッダーを後から描画するページは、描画の後に呼ぶ）
 *
 * GitHub Pages の base path（/On-a-journey/）を前提に絶対パスで構築。
 * ────────────────────────────────────────────────────────── */
(function () {
  var BASE = '/On-a-journey';

  // 8層の並び（docs/architecture/UI_STORY_DESIGN.md §8 の6層に、2026-12-25 ④相場の局面・⑤テーマを足した。UI-STORY-REDESIGN-1 段階①）。
  // ナビと HOME のカードはこの定義だけから作る。tag・title・desc・cls・status は HOME のカード用
  var HOME = { key: 'home', label: 'HOME', href: BASE + '/' };

  var LAYERS = [
    { name: '① 地合い', question: '今日の市場は強いか弱いか', items: [
      { key: 'mp', label: 'MARKET Pulse', href: BASE + '/market-monitor/market-pulse/',
        cls: 'card-mp', tag: 'market summary', title: ['MARKET', 'Pulse'], desc: '今日の市場の強弱と資金の動き' }
    ] },
    { name: '② 景気', question: '景気後退が近づいているか', items: [
      { key: 'macro', label: 'MACRO Pulse', href: BASE + '/market-monitor/macro-pulse/',
        cls: 'card-macro', tag: 'macro analysis', title: ['MACRO', 'Pulse'], desc: '景気後退の兆し', status: 'LIVE · v6.0' }
    ] },
    { name: '③ 金利', question: '次の利下げ・利上げはいつか', items: [
      { key: 'rates', label: 'RATE Pulse', href: BASE + '/market-monitor/rates/',
        cls: 'card-rates', tag: 'rates & credit', title: ['RATE', 'Pulse'], desc: '金利とクレジット。利上げ・利下げの転換の近さ' }
    ] },
    { name: '④ 相場の局面', question: '今は何相場か', items: [
      { key: 'regime', label: 'REGIME Pulse', href: BASE + '/market-monitor/regime/',
        cls: 'card-regime', tag: 'market regime', title: ['REGIME', 'Pulse'], desc: '相場の局面。今の型と急な下げの起きやすさ' }
    ] },
    { name: '⑤ テーマ', question: '今とらえるテーマはどれか', items: [
      { key: 'theme', label: 'THEME Pulse', href: BASE + '/market-monitor/theme/',
        cls: 'card-theme', tag: 'market themes', title: ['THEME', 'Pulse'], desc: 'テーマの規模・永続性・時期と、始まりかけの候補' }
    ] },
    { name: '⑥ 候補', question: 'どの銘柄を見るか', items: [
      { key: 'universe', label: 'WIDE Scan', href: BASE + '/value-monitor/universe_screen/',
        cls: 'card-universe', tag: 's&p500 screen', title: ['WIDE', 'Scan'], desc: '浅い段。S&P500から深掘りする候補を探す' },
      { key: 'stonks', label: 'STONKS Silo', href: BASE + '/value-monitor/stonks-silo/',
        cls: 'card-stonks', tag: 'deficit growth', title: ['STONKS', 'Silo'], desc: '赤字の成長企業から候補を探す' },
      { key: 'eps', label: 'EPS Analyzer', href: BASE + '/value-monitor/adjusted_eps_analyzer/',
        cls: 'card-vm', tag: 'equity analysis', title: ['EPS', 'Analyzer'], desc: '調整後EPSから割安な銘柄を探す' },
      { key: 'tanuki-score', label: 'TANUKI Score', href: BASE + '/value-monitor/tanuki_score/',
        cls: 'card-score', tag: 'integrated signal', title: ['TANUKI', 'Score'], desc: '全銘柄から仕込み時の候補を探す' }
    ] },
    { name: '⑦ 個別', question: 'この銘柄をどう見るか', items: [
      { key: 'tanuki', label: 'TANUKI Valuation', href: BASE + '/value-monitor/tanuki_valuation/',
        cls: 'card-tanuki', tag: 'valuation engine', title: ['TANUKI', 'Valuation'], desc: '銘柄の理論株価と割安度を見る' },
      { key: 'hype', label: 'HYPE Core', href: BASE + '/value-monitor/hypecore/',
        cls: 'card-hypecore', tag: 'lifecycle analysis', title: ['HYPE', 'Core'], desc: '銘柄の期待と実体のずれを見る', countId: 'hypecore-status-count' }
    ] },
    { name: '⑧ 保有', question: '持っているものは大丈夫か', items: [
      { key: 'portfolio', label: 'Portfolio', href: BASE + '/portfolio/',
        cls: 'card-portfolio', tag: 'portfolio tracker', title: ['Portfolio', '\u00a0'], desc: '保有の評価損益と理論株価との差' },
      { key: 'tail', label: 'TANUKI Tail', href: BASE + '/portfolio/tail/',
        cls: 'card-tail', tag: 'thesis tracker', title: ['TANUKI', 'Tail'], desc: '保有の投資テーゼが崩れていないか' }
    ] }
  ];

  var ITEMS = LAYERS.reduce(function (all, l) { return all.concat(l.items); }, [HOME]);

  function el(tag, cls, text) {
    var e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text) e.textContent = text;
    return e;
  }

  function link(it, activeKey) {
    var a = el('a', it.key === activeKey ? 'active' : '', it.label);
    a.href = it.href;
    return a;
  }

  function build(activeKey) {
    var nav = el('nav', 'site-nav');
    [{ name: '', items: [HOME] }].concat(LAYERS).forEach(function (layer) {
      var group = el('span', 'nav-layer');
      group.appendChild(el('span', 'nav-layer-name', layer.name || '\u00a0'));
      var links = el('span', 'nav-layer-links');
      layer.items.forEach(function (it) { links.appendChild(link(it, activeKey)); });
      group.appendChild(links);
      nav.appendChild(group);
    });
    return nav;
  }

  // HOME のカード（[data-site-cards] に層の見出し→カードの順で描く）
  function renderCards(root) {
    root.textContent = '';
    LAYERS.forEach(function (layer) {
      root.appendChild(el('div', 'sec', layer.name + ' — ' + layer.question));
      var grid = el('div', 'cards');
      layer.items.forEach(function (it) {
        var a = el('a', 'card ' + it.cls);
        a.href = it.href;
        a.appendChild(el('div', 'card-tag', it.tag));
        var title = el('div', 'card-title', it.title[0]);
        title.appendChild(el('br'));
        title.appendChild(document.createTextNode(it.title[1]));
        a.appendChild(title);
        a.appendChild(el('div', 'card-desc', it.desc));
        var footer = el('div', 'card-footer');
        var status = el('div', 'card-status');
        status.appendChild(el('span', 'dot dot-live'));
        status.appendChild(document.createTextNode(it.status || (it.countId ? 'LIVE · ' : 'LIVE')));
        if (it.countId) {
          var count = el('span');
          count.id = it.countId;
          status.appendChild(count);
        }
        footer.appendChild(status);
        footer.appendChild(el('span', 'card-arrow', '→'));
        a.appendChild(footer);
        grid.appendChild(a);
      });
      root.appendChild(grid);
    });
  }

  function init() {
    var active = document.body.getAttribute('data-tool') || 'home';
    var cards = document.querySelector('[data-site-cards]');
    if (cards) renderCards(cards);
    // 既存の .nav-links / [data-site-nav] を全部置換
    var targets = document.querySelectorAll('.nav-links, [data-site-nav]');
    targets.forEach(function (t) {
      var fresh = build(active);
      t.parentNode.replaceChild(fresh, t);
      centerActive(fresh);
    });
  }

  // NAV-MOBILE-1: スマホ幅（site-theme.css の 640px 以下）ではナビが横スクロールの1行になるので、
  // 現在のツールをナビの中央に寄せる。scrollIntoView はページ（window）も横に動かすため使わず、ナビの scrollLeft だけ変える
  // ヘッダーが後から表示される（認証の画面の後）・フォントの読み込みや隣の要素でナビの幅が後から変わるページがあるため、
  // ナビ・現在のツールの大きさが変わるたびに寄せ直す。人がナビを触ったら寄せ直しをやめる
  function centerActive(nav) {
    if (!window.matchMedia || !window.matchMedia('(max-width: 640px)').matches) return;
    var a = nav.querySelector('a.active');
    if (!a) return;
    var center = function () {
      var nr = nav.getBoundingClientRect();
      if (!nr.width) return;
      var ar = a.getBoundingClientRect();
      nav.scrollLeft += (ar.left + ar.width / 2) - (nr.left + nr.width / 2);
    };
    center();
    if (!window.ResizeObserver) return;
    var ro = new ResizeObserver(center);
    ro.observe(nav);
    ro.observe(a);
    ['pointerdown', 'touchstart', 'wheel'].forEach(function (ev) {
      nav.addEventListener(ev, function () { ro.disconnect(); }, { once: true, passive: true });
    });
  }

  window.SiteNav = { LAYERS: LAYERS, ITEMS: ITEMS, apply: init };

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
