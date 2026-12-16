/* تطبيق العيلة — منطق التطبيق
   الاتصال: وسيط رسائل عام (MQTT) بدون حساب. البيانات بتمشي في قناة بكود عشوائي. */
(function () {
  "use strict";

  var BROKER = "wss://broker.emqx.io:8084/mqtt";
  var ROOT = "fam1";
  var LS = "famApp.v1";

  var S = {
    role: null,          // 'parent' | 'child'
    room: null,
    name: "",
    childId: null,
    consent: false,
    sharing: true,
    home: null,          // {lat,lon} لولي الأمر
    myPos: null,
    messages: [],
    kids: {},            // id -> kid state
    inflight: {},        // rid -> {cid, kind}
    seenAlerts: {}
  };

  /* ---------------- helpers ---------------- */
  function $(id) { return document.getElementById(id); }
  function show(id) {
    ["view-start", "view-parent", "view-consent", "view-child"].forEach(function (v) {
      $(v).classList.toggle("hidden", v !== id);
    });
    window.scrollTo(0, 0);
  }
  function esc(s) {
    return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) {
      return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c];
    });
  }
  function rnd(n) {
    var a = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789", s = "";
    for (var i = 0; i < n; i++) s += a[Math.floor(Math.random() * a.length)];
    return s;
  }
  function nowTime() {
    var d = new Date(), h = d.getHours(), m = d.getMinutes(), suf = h >= 12 ? "م" : "ص";
    h = h % 12; if (h === 0) h = 12;
    return h + ":" + (m < 10 ? "0" : "") + m + " " + suf;
  }
  function haversine(a, b) {
    if (!a || !b) return null;
    var R = 6371000, dLat = (b.lat - a.lat) * Math.PI / 180, dLon = (b.lon - a.lon) * Math.PI / 180;
    var la1 = a.lat * Math.PI / 180, la2 = b.lat * Math.PI / 180;
    var h = Math.sin(dLat / 2) * Math.sin(dLat / 2) + Math.cos(la1) * Math.cos(la2) * Math.sin(dLon / 2) * Math.sin(dLon / 2);
    return 2 * R * Math.asin(Math.sqrt(h));
  }
  function distText(m) {
    if (m == null) return "—";
    return m < 1000 ? Math.round(m) + " متر" : (m / 1000).toFixed(1).replace(".", "٫") + " كم";
  }
  function agoText(ts) {
    if (!ts) return "—";
    var s = Math.max(0, Math.round((Date.now() - ts) / 1000));
    if (s < 20) return "دلوقتي";
    if (s < 60) return "من " + s + " ثانية";
    var m = Math.round(s / 60);
    if (m < 60) return "من " + m + " دقيقة";
    var h = Math.round(m / 60);
    if (h < 24) return "من " + h + " ساعة";
    return "من " + Math.round(h / 24) + " يوم";
  }
  function toast(t) {
    $("toastText").textContent = t;
    $("toast").classList.add("on");
    clearTimeout(toast._t);
    toast._t = setTimeout(function () { $("toast").classList.remove("on"); }, 2600);
  }
  function sheet(html) {
    var el = $("sheet");
    el.innerHTML = html;
    var fr = S.role === "child";
    el.setAttribute("dir", fr ? "ltr" : "rtl");
    el.style.textAlign = fr ? "left" : "right";
    $("overlay").classList.add("on");
  }
  function closeSheet() { $("overlay").classList.remove("on"); }
  $("overlay").addEventListener("click", function (e) { if (e.target === this) closeSheet(); });

  function save() {
    try {
      localStorage.setItem(LS, JSON.stringify({
        role: S.role, room: S.room, name: S.name, childId: S.childId,
        consent: S.consent, sharing: S.sharing, home: S.home, messages: S.messages.slice(-60)
      }));
    } catch (e) {}
  }
  function load() {
    try {
      var d = JSON.parse(localStorage.getItem(LS) || "null");
      if (d) { for (var k in d) if (d[k] !== undefined && d[k] !== null) S[k] = d[k]; }
    } catch (e) {}
  }

  /* ---------------- notifications ---------------- */
  function notify(title, body) {
    try {
      if (window.Notification && Notification.permission === "granted") {
        new Notification(title, { body: body, icon: "icon-192.png", dir: "rtl", lang: "ar" });
      }
    } catch (e) {}
    if (navigator.vibrate) { try { navigator.vibrate([120, 80, 120]); } catch (e) {} }
  }

  /* ---------------- MQTT ---------------- */
  var client = null, connected = false, queue = [];
  function setConn(on) {
    connected = on;
    var el = $("hdrConn");
    el.textContent = S.role === "child" ? (on ? "Connecte" : "Connexion...") : (on ? "متصل" : "بيحاول يتصل");
    el.className = "conn " + (on ? "on" : "off");
  }
  function myId() { return S.role === "parent" ? "parent" : (S.childId || "child"); }
  function topicState(id) { return ROOT + "/" + S.room + "/state/" + id; }
  function topicEv() { return ROOT + "/" + S.room + "/ev"; }

  function connect() {
    if (client || !S.room) return;
    client = mqtt.connect(BROKER, {
      clientId: "fam_" + rnd(12).toLowerCase(),
      clean: true, reconnectPeriod: 3000, connectTimeout: 12000, keepalive: 30
    });
    client.on("connect", function () {
      setConn(true);
      client.subscribe([topicEv(), ROOT + "/" + S.room + "/state/+"], { qos: 0 });
      queue.forEach(function (m) { client.publish(m.t, m.p, m.o || {}); });
      queue = [];
      if (S.role === "child" && S.consent && S.sharing) publishState(true);
    });
    client.on("reconnect", function () { setConn(false); });
    client.on("close", function () { setConn(false); });
    client.on("error", function () { setConn(false); });
    client.on("message", function (t, payload) {
      var txt = payload.toString();
      var d = null;
      try { d = JSON.parse(txt); } catch (e) { return; }
      if (t.indexOf("/state/") > -1) onState(d);
      else onEvent(d);
    });
  }
  function pub(topic, obj, opts) {
    var p = JSON.stringify(obj);
    if (!connected) { queue.push({ t: topic, p: p, o: opts || {} }); return; }
    client.publish(topic, p, opts || {});
  }

  /* ---------------- child state ---------------- */
  function batteryInfo() {
    return new Promise(function (res) {
      if (!navigator.getBattery) return res({ level: null, charging: null });
      navigator.getBattery().then(function (b) {
        res({ level: Math.round(b.level * 100), charging: !!b.charging });
      }).catch(function () { res({ level: null, charging: null }); });
    });
  }
  var activeToday = { day: null, secs: 0 }, tick = null;
  function activeTick() {
    var today = new Date().toDateString();
    if (activeToday.day !== today) { activeToday.day = today; activeToday.secs = 0; }
    if (document.visibilityState === "visible") activeToday.secs += 5;
  }
  setInterval(activeTick, 5000);
  setInterval(function () { if (tick) tick(); }, 1000);

  function publishState(force) {
    if (S.role !== "child" || !S.consent) return;
    batteryInfo().then(function (b) {
      var p = S.myPos || {};
      var msg = {
        t: "state", id: S.childId, name: S.name || "الطفل",
        lat: p.lat || null, lon: p.lon || null, acc: p.acc || null, ts: Date.now(),
        battery: b.level, charging: b.charging,
        online: navigator.onLine !== false,
        net: (navigator.connection && navigator.connection.effectiveType) || null,
        sharing: !!S.sharing, activeSec: activeToday.secs, status: S.status || null
      };
      if (window.AndroidBridge) {
        // على أندرويد الخدمة الأصلية هي اللي بتبعت الحالة (بتشتغل حتى والتطبيق مقفول)،
        // فالصفحة ما تبعتش حالتها عشان مايحصلش تكرار أو تعارض.
        try { msg.bgLoc = AndroidBridge.hasBackgroundLocation(); } catch (e) {}
      } else {
        pub(topicState(S.childId), msg, { retain: true, qos: 0 });
      }
      $("cBatt").textContent = b.level == null ? "—" : b.level + "%" + (b.charging ? " ⚡" : "");
      $("cNet").textContent = msg.online ? (msg.net ? msg.net.toUpperCase() : "connecte") : "hors ligne";
      $("cGeo").textContent = p.lat ? "lue" : "—";
      if (force) save();
    });
  }

  var watchId = null;
  function startGeo() {
    if (!navigator.geolocation) { toast("Ton navigateur ne gère pas la position"); return; }
    if (watchId != null) return;
    watchId = navigator.geolocation.watchPosition(function (pos) {
      S.myPos = { lat: pos.coords.latitude, lon: pos.coords.longitude, acc: Math.round(pos.coords.accuracy || 0) };
      publishState();
    }, function (err) {
      if (err.code === 1) toast("Autorisation de position refusée");
      else toast("Impossible de lire la position pour le moment");
    }, { enableHighAccuracy: true, maximumAge: 5000, timeout: 20000 });
  }
  function stopGeo() {
    if (watchId != null && navigator.geolocation) navigator.geolocation.clearWatch(watchId);
    watchId = null;
  }

  /* ---------------- child UI ---------------- */
  function renderChild() {
    var on = !!S.sharing;
    $("childBannerTitle").textContent = on ? "Partage activé" : "Partage arrêté";
    $("childBannerSub").textContent = on
      ? "Ton parent reçoit ta position et ta batterie"
      : "Rien n'est partagé, et ton parent a été prévenu";
    $("childBanner").classList.toggle("off", !on);
    $("btnStopShare").classList.toggle("hidden", !on);
    $("btnStartShare").classList.toggle("hidden", on);
    var box = $("btnStopShare").parentElement;
    if (box && box.classList.contains("grid2")) box.style.gridTemplateColumns = on ? "1fr 1fr" : "1fr";
    $("childRoomHint").textContent = "Code famille : " + (S.room || "—");
    renderThread("threadC");
  }
  function setSharing(on) {
    S.sharing = on; save();
    if (on) {
      if (window.AndroidBridge) { try { AndroidBridge.startSharing(S.room, S.childId, S.name); } catch (e) {} }
      startGeo(); publishState(true);
      pub(topicEv(), { t: "ev", kind: "sharing", cid: S.childId, name: S.name, on: true, ts: Date.now() });
      toast("Le partage est réactivé");
    } else {
      if (window.AndroidBridge) { try { AndroidBridge.stopSharing(); } catch (e) {} }
      stopGeo();
      pub(topicState(S.childId), {
        t: "state", id: S.childId, name: S.name, sharing: false, ts: Date.now(),
        lat: null, lon: null, battery: null, online: navigator.onLine !== false
      }, { retain: true, qos: 0 });
      pub(topicEv(), { t: "ev", kind: "sharing", cid: S.childId, name: S.name, on: false, ts: Date.now() });
      toast("Le partage est arrêté");
    }
    renderChild();
  }

  /* ---------------- parent state ---------------- */
  var map = null, markers = {}, meMarker = null, homeMarker = null, homeCircle = null, mapReady = false;

  function initMap() {
    if (mapReady || typeof L === "undefined") return;
    map = L.map("map", { zoomControl: true, attributionControl: true }).setView([30.2965, 31.7455], 13);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
      maxZoom: 19, attribution: "© مساهمو OpenStreetMap"
    }).addTo(map);
    mapReady = true;
  }
  function childIcon(kid) {
    return L.divIcon({
      className: "", iconSize: [38, 38], iconAnchor: [19, 38],
      html: '<div class="pin-child" style="background:' + kid.color + '"><span>' + esc((kid.name || "؟").slice(0, 1)) + "</span></div>"
    });
  }
  function upsertMarker(kid) {
    if (!mapReady || kid.lat == null) return;
    var ll = [kid.lat, kid.lon];
    if (markers[kid.id]) { markers[kid.id].setLatLng(ll); markers[kid.id].setIcon(childIcon(kid)); }
    else markers[kid.id] = L.marker(ll, { icon: childIcon(kid) }).addTo(map);
    markers[kid.id].bindTooltip(kid.name + " · " + agoText(kid.ts), { permanent: false });
  }
  function renderHome() {
    if (!mapReady) return;
    if (homeMarker) { map.removeLayer(homeMarker); homeMarker = null; }
    if (homeCircle) { map.removeLayer(homeCircle); homeCircle = null; }
    if (S.home) {
      homeMarker = L.marker([S.home.lat, S.home.lon], {
        icon: L.divIcon({ className: "", html: '<div class="pin-home"><svg viewBox="0 0 24 24" fill="#0f766e" style="width:22px;height:22px"><path d="M12 3 2 11h3v9h6v-6h2v6h6v-9h3z"/></svg></div>', iconSize: [24, 24], iconAnchor: [12, 12] })
      }).addTo(map);
      homeCircle = L.circle([S.home.lat, S.home.lon], { radius: 150, color: "#0f766e", weight: 1, fillOpacity: 0.08 }).addTo(map);
    }
  }

  function onState(d) {
    if (S.role !== "parent" || !d || !d.id) return;
    var kid = S.kids[d.id] || { id: d.id, name: d.name || "طفل", color: "#0f766e" };
    var colors = ["#0f766e", "#db2777", "#f59e0b", "#2563eb", "#7c3aed", "#0891b2"];
    if (!S.kids[d.id]) kid.color = colors[Object.keys(S.kids).length % colors.length];
    for (var k in d) kid[k] = d[k];
    S.kids[d.id] = kid;
    upsertMarker(kid);
    if (!S._fitted) S._fitted = {};
    if (kid.lat != null && !S._fitted[kid.id]) { S._fitted[kid.id] = 1; setTimeout(fitKids, 300); }
    $("mapHint").textContent = "بيتحدّث تلقائي · آخر إشارة " + agoText(d.ts);
    renderKids();

    // تنبيه وقف المشاركة
    if (d.sharing === false && !S.seenAlerts["stop_" + d.id + "_" + d.ts]) {
      S.seenAlerts["stop_" + d.id + "_" + d.ts] = 1;
      $("stopText").textContent = (d.name || "الطفل") + " أوقف المشاركة دلوقتي";
      $("alertStop").classList.add("on");
      notify("المشاركة اتوقفت", (d.name || "الطفل") + " أوقف المشاركة");
      addSys((d.name || "الطفل") + " أوقف المشاركة");
    }
    // تنبيه الوصول
    if (S.home && d.lat != null && d.sharing !== false) {
      var dist = haversine(S.home, { lat: d.lat, lon: d.lon });
      var key = "home_" + d.id;
      var inside = dist != null && dist < 150;
      if (inside && S.seenAlerts[key] !== true) {
        S.seenAlerts[key] = true;
        $("arriveText").textContent = (d.name || "الطفل") + " وصل البيت · " + nowTime();
        $("alertArrive").classList.add("on");
        notify("وصل", (d.name || "الطفل") + " وصل البيت");
        addSys((d.name || "الطفل") + " وصل البيت");
      } else if (!inside && dist != null && dist > 250) {
        S.seenAlerts[key] = false;
      }
    }
  }

  function activeText(sec) {
    sec = sec || 0;
    if (sec < 60) return "أقل من دقيقة";
    return Math.round(sec / 60) + " دقيقة";
  }
  function renderKids() {
    var box = $("kids");
    var ids = Object.keys(S.kids);
    if (!ids.length) {
      box.innerHTML = '<p class="small muted" style="margin:0">لسه مفيش جهاز طفل متوصل. ابعت للطفل لينك الدخول واطلب منه يوافق.</p>';
      $("kidsHint").textContent = "0";
      return;
    }
    $("kidsHint").textContent = ids.length + " جهاز";
    box.innerHTML = ids.map(function (id) {
      var k = S.kids[id];
      var stale = !k.ts || Date.now() - k.ts > 45000;
      var dist = (S.myPos && k.lat != null) ? haversine(S.myPos, { lat: k.lat, lon: k.lon }) : null;
      var statusChip = k.sharing === false
        ? '<span class="chip bad"><span class="dot"></span>المشاركة متوقفة</span>'
        : stale ? '<span class="chip off"><span class="dot"></span>مفيش إشارة</span>'
        : '<span class="chip ok"><span class="dot"></span>بيشارك</span>';
      var batt = (k.battery == null) ? "—" : k.battery + "%" + (k.charging ? " ⚡" : "");
      return '<div class="kid">' +
        '<div class="row">' +
          '<div class="av" style="background:' + k.color + '">' + esc((k.name || "؟").slice(0, 1)) + "</div>" +
          '<div class="who"><b>' + esc(k.name) + "</b><small>آخر ظهور: " + agoText(k.ts) + "</small></div>" +
          statusChip +
        "</div>" +
        '<div class="metrics">' +
          '<div class="metric">البطارية <b>' + batt + "</b></div>" +
          '<div class="metric">المسافة منك <b>' + distText(dist) + "</b></div>" +
          '<div class="metric">التطبيق مفتوح <b>' + activeText(k.activeSec) + "</b></div>" +
          '<div class="metric">وقت الشاشة اليوم <b>' + (k.usage && k.usage.available ? k.usage.screenMin + " دقيقة" : "—") + "</b></div>" +
        "</div>" +
        '<div class="acts">' +
          '<button class="btn" type="button" data-req="camera" data-kid="' + id + '">صورة من الكاميرا</button>' +
          '<button class="btn" type="button" data-req="gallery" data-kid="' + id + '">صورة من الاستوديو</button>' +
          '<button class="btn" type="button" data-lock="' + id + '" style="grid-column:1/-1">قفل شاشة الجهاز</button>' +
        "</div>" +
      "</div>";
    }).join("");
    var locks = box.querySelectorAll("button[data-lock]");
    for (var j = 0; j < locks.length; j++) {
      locks[j].onclick = function () {
        var cid = this.getAttribute("data-lock");
        pub(topicEv(), { t: "ev", kind: "lock", cid: cid, ts: Date.now() });
        addSys("طلب قفل الشاشة اتبعت");
        toast("الطلب اتبعت — بينفذ لو الطفل مسموح بتطبيق أندرويد");
      };
    }
    var btns = box.querySelectorAll("button[data-req]");
    for (var i = 0; i < btns.length; i++) {
      btns[i].onclick = function () { askPhoto(this.getAttribute("data-kid"), this.getAttribute("data-req")); };
    }
  }

  function askPhoto(cid, kind) {
    var kid = S.kids[cid] || {};
    if (kid.sharing === false) { toast("المشاركة متوقفة عند " + (kid.name || "الطفل")); return; }
    var rid = rnd(6);
    S.inflight[rid] = { cid: cid, kind: kind };
    pub(topicEv(), { t: "ev", kind: "req", rid: rid, cid: cid, req: kind, ts: Date.now() });
    sheet('<h3>طلب ' + (kind === "camera" ? "صورة من الكاميرا" : "صورة من الاستوديو") + "</h3>" +
      '<p class="sub">الطلب اتبعت لجهاز ' + esc(kid.name || "الطفل") + '. مفيش حاجة بتوصل غير لما هو يوافق.</p>' +
      '<div class="note">مستنيين موافقته…</div>' +
      '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">تمام</button>');
  }

  /* ---------------- events ---------------- */
  function onEvent(d) {
    if (!d || !d.kind) return;
    if (d.sid && d.sid === myId()) return;
    if (d.kind === "msg") { addMsg(d.from, d.text, d.role); }
    else if (d.kind === "voice") { addVoice(d); }
    else if (d.kind === "sos") {
      if (S.role === "parent") {
        $("sosText").textContent = (d.name || "الطفل") + " ضغط زرار الاستغاثة · " + nowTime();
        $("alertSos").classList.add("on");
        notify("نداء استغاثة", (d.name || "الطفل") + " بيستغيث");
        addSys("نداء استغاثة من " + (d.name || "الطفل"));
      } else {
        addSys("Ton SOS est arrivé à ton parent");
      }
    }
    else if (d.kind === "status") {
      if (S.role === "parent") {
        addSys((d.name || "الطفل") + ": " + (d.value === "fine" ? "أنا كويس" : "مش كويس"));
        if (d.value !== "fine") notify("مش كويس", (d.name || "الطفل") + " قال إنه مش كويس");
      }
    }
    else if (d.kind === "req" && S.role === "child") {
      if (d.cid !== S.childId) return;
      if (!S.consent || !S.sharing) {
        pub(topicEv(), { t: "ev", kind: "reqres", rid: d.rid, cid: S.childId, ok: false, why: "stopped" });
        return;
      }
      childRequestSheet(d);
    }
    else if (d.kind === "reqres" && S.role === "parent") {
      var inf = S.inflight[d.rid];
      var kid = (inf && S.kids[inf.cid]) || {};
      if (d.ok === false) {
        closeSheet();
        toast((kid.name || "الطفل") + " رفض الطلب");
        addSys((kid.name || "الطفل") + " رفض طلب الصورة");
        delete S.inflight[d.rid];
      }
    }
    else if (d.kind === "photo" && S.role === "parent") {
      var inf2 = S.inflight[d.rid];
      var k2 = (inf2 && S.kids[inf2.cid]) || {};
      delete S.inflight[d.rid];
      sheet("<h3>صورة من " + esc(k2.name || d.name || "الطفل") + "</h3>" +
        '<p class="sub">وافق على الطلب · ' + nowTime() + "</p>" +
        '<img class="shot" src="' + d.data + '" alt="صورة من جهاز الطفل">' +
        '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">تمام</button>');
      addSys("وصلت صورة من " + (k2.name || d.name || "الطفل"));
      notify("وصلت صورة", "صورة من " + (k2.name || "الطفل"));
    }
    else if (d.kind === "lock" && S.role === "child") {
      if (window.AndroidBridge && AndroidBridge.lock()) addSys("Ton parent a verrouille l'ecran");
      else addSys("Demande de verrouillage : l'appli Android doit etre installee et autorisee");
    }
    else if (d.kind === "sharing" && S.role === "parent") {
      // يُعالج في onState (retained) — هنا نسجل في المحادثة بس لو الطلب وقف
    }
  }

  /* ---------------- child: طلب صورة ---------------- */
  function childRequestSheet(d) {
    var kindTxt = d.req === "camera" ? "une photo avec la caméra" : "une photo depuis la galerie";
    sheet("<h3>Demande de ton parent</h3>" +
      '<p class="sub">Demande : ' + kindTxt + ". Si tu refuses, rien n'est envoyé.</p>" +
      '<div class="note">C\'est une demande précise, pas un accès permanent.</div>' +
      '<button class="btn primary" id="reqYes" type="button">J\'accepte</button>' +
      '<button class="btn ghost" id="reqNo" type="button" style="margin-top:8px">Je refuse</button>');
    $("reqYes").onclick = function () {
      if (d.req === "camera") openCamera(d);
      else openGallery(d);
    };
    $("reqNo").onclick = function () {
      closeSheet();
      pub(topicEv(), { t: "ev", kind: "reqres", rid: d.rid, cid: S.childId, ok: false });
      toast("Refusé");
    };
  }

  function compress(dataUrl, max, q) {
    return new Promise(function (res) {
      var img = new Image();
      img.onload = function () {
        var r = Math.min(1, max / Math.max(img.width, img.height));
        var c = document.createElement("canvas");
        c.width = Math.round(img.width * r); c.height = Math.round(img.height * r);
        c.getContext("2d").drawImage(img, 0, 0, c.width, c.height);
        res(c.toDataURL("image/jpeg", q));
      };
      img.onerror = function () { res(null); };
      img.src = dataUrl;
    });
  }
  function sendPhoto(d, dataUrl) {
    compress(dataUrl, 1000, 0.62).then(function (out) {
      if (!out) { toast(S.role === "child" ? "La photo n'est pas nette, réessaie" : "الصورة مش واضحة، جرب تاني"); return; }
      pub(topicEv(), { t: "ev", kind: "photo", rid: d.rid, cid: S.childId, name: S.name, data: out, ts: Date.now() });
      addSys("Ta photo a été envoyée à ton parent");
    });
  }
  var camStream = null;
  function openCamera(d) {
    sheet("<h3>Photo avec la caméra</h3>" +
      '<p class="sub">La caméra s\'ouvre chez toi, c\'est toi qui prends la photo.</p>' +
      '<video id="cam" autoplay playsinline muted></video>' +
      '<button class="btn primary" id="camShot" type="button" style="margin-top:10px">Prendre et envoyer</button>' +
      '<button class="btn ghost" id="camCancel" type="button" style="margin-top:8px">Annuler</button>');
    var v = $("cam");
    navigator.mediaDevices.getUserMedia({ video: { facingMode: "user" }, audio: false })
      .then(function (st) { camStream = st; v.srcObject = st; })
      .catch(function () { toast("Impossible d\'ouvrir la caméra"); closeSheet(); });
    $("camCancel").onclick = function () { stopCam(); closeSheet(); };
    $("camShot").onclick = function () {
      var c = document.createElement("canvas");
      c.width = v.videoWidth || 720; c.height = v.videoHeight || 960;
      c.getContext("2d").drawImage(v, 0, 0, c.width, c.height);
      sendPhoto(d, c.toDataURL("image/jpeg", 0.9));
      stopCam(); closeSheet();
    };
  }
  function stopCam() { if (camStream) { camStream.getTracks().forEach(function (t) { t.stop(); }); camStream = null; } }
  function openGallery(d) {
    closeSheet();
    var inp = $("filePick");
    inp.value = "";
    inp.onchange = function () {
      var f = inp.files && inp.files[0];
      if (!f) return;
      var fr = new FileReader();
      fr.onload = function () { sendPhoto(d, fr.result); };
      fr.readAsDataURL(f);
    };
    inp.click();
  }

  /* ---------------- thread ---------------- */
  function addMsg(from, text, role) {
    S.messages.push({ from: from, text: text, time: nowTime(), kind: "text", role: role || "" });
    save(); renderThread(S.role === "parent" ? "threadP" : "threadC");
  }
  function addVoice(d) {
    S.messages.push({ from: d.from, time: nowTime(), kind: "voice", mime: d.mime || "audio/webm", data: d.data, role: d.role || "" });
    save(); renderThread(S.role === "parent" ? "threadP" : "threadC");
  }
  function addSys(text) {
    S.messages.push({ from: "", text: text, time: nowTime(), kind: "sys" });
    save(); renderThread(S.role === "parent" ? "threadP" : "threadC");
  }
  function renderThread(id) {
    var box = $(id);
    if (!box) return;
    box.innerHTML = S.messages.map(function (m) {
      if (m.kind === "sys") return '<div class="msg sys">' + esc(m.text) + '<span class="t">' + esc(m.time) + "</span></div>";
      var mine = (S.role === "parent" && m.role === "parent") || (S.role === "child" && m.role === "child");
      var body = m.kind === "voice"
        ? '<audio controls preload="none" src="data:' + m.mime + ";base64," + m.data + '"></audio>'
        : esc(m.text);
      return '<div class="msg ' + (mine ? "out" : "in") + '">' + body +
        '<span class="t">' + esc(m.from || "") + " · " + esc(m.time) + "</span></div>";
    }).join("");
    box.scrollTop = box.scrollHeight;
  }

  var media = null, chunks = [];
  function toggleVoice() {
    if (media && media.state === "recording") { media.stop(); return; }
    if (!navigator.mediaDevices || !window.MediaRecorder) { toast(S.role === "child" ? "Ton navigateur ne gere pas l'enregistrement" : "المتصفح مش بيدعم التسجيل"); return; }
    navigator.mediaDevices.getUserMedia({ audio: true }).then(function (st) {
      chunks = [];
      media = new MediaRecorder(st);
      media.ondataavailable = function (e) { if (e.data.size) chunks.push(e.data); };
      media.onstop = function () {
        st.getTracks().forEach(function (t) { t.stop(); });
        var blob = new Blob(chunks, { type: media.mimeType || "audio/webm" });
        if (blob.size < 400) { toast(S.role === "child" ? "Enregistrement trop court" : "التسجيل قصير جدًا"); return; }
        var fr = new FileReader();
        fr.onload = function () {
          var b64 = String(fr.result).split(",")[1];
          var from = S.role === "parent" ? "الأب" : (S.name || "الطفل");
          var role = S.role;
          pub(topicEv(), { t: "ev", kind: "voice", from: from, role: role, sid: myId(), mime: blob.type, data: b64, ts: Date.now() });
          addVoice({ from: from, mime: blob.type, data: b64, role: role });
        };
        fr.readAsDataURL(blob);
      };
      media.start();
      toast(S.role === "child" ? "Enregistrement... appuie encore pour arrêter" : "بنسجل… دوس تاني للإنهاء");
    }).catch(function () { toast(S.role === "child" ? "Impossible d'enregistrer" : "مش قادرين نسجل الصوت"); });
  }

  /* ---------------- parent geo ---------------- */
  function locateParent(setHome) {
    if (!navigator.geolocation) { toast("Ton navigateur ne gère pas la position"); return; }
    toast("بنجيب موقعك…");
    navigator.geolocation.getCurrentPosition(function (pos) {
      S.myPos = { lat: pos.coords.latitude, lon: pos.coords.longitude };
      if (setHome) {
        S.home = { lat: S.myPos.lat, lon: S.myPos.lon }; save(); renderHome();
        toast("تم تحديد البيت · هنبهك لما حد يوصل");
      }
      if (mapReady) {
        var ll = [S.myPos.lat, S.myPos.lon];
        if (meMarker) meMarker.setLatLng(ll);
        else meMarker = L.marker(ll, {
          icon: L.divIcon({ className: "", html: '<div class="pin-me">أ</div>', iconSize: [26, 26], iconAnchor: [13, 13] })
        }).addTo(map);
        map.setView(ll, map.getZoom() < 14 ? 15 : map.getZoom());
      }
      renderKids();
    }, function () { toast("مش قادرين نقرا موقعك — اسمح بالموقع من المتصفح"); }, { enableHighAccuracy: true, timeout: 15000 });
  }
  function fitKids() {
    if (!mapReady) return;
    var pts = [];
    Object.keys(S.kids).forEach(function (id) {
      var k = S.kids[id];
      if (k.lat != null) pts.push([k.lat, k.lon]);
    });
    if (S.home) pts.push([S.home.lat, S.home.lon]);
    if (!pts.length) { toast("لسه مفيش مواقع"); return; }
    if (pts.length === 1) map.setView(pts[0], 16, { animate: false });
    else map.fitBounds(pts, { padding: [70, 90] });
  }

  /* ---------------- menu ---------------- */
  function openMenu() {
    if (S.role === "child") {
      sheet("<h3>Menu</h3>" +
        '<p class="sub">Code famille : <b dir="ltr">' + esc(S.room || "—") + "</b></p>" +
        '<button class="btn ghost" id="mNotify" type="button">Activer les notifications</button>' +
        '<button class="btn ghost" id="mLimits" type="button" style="margin-top:8px">Ce qui marche et ce qui demande l\'appli Android</button>' +
        '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">Fermer</button>');
      $("mNotify").onclick = function () {
        if (window.Notification) Notification.requestPermission().then(function (p) { toast(p === "granted" ? "Notifications activées" : "Notifications refusées"); });
      };
      $("mLimits").onclick = function () { limitsSheet(); };
      return;
    }
    sheet("<h3>القائمة</h3>" +
      '<p class="sub">كود العيلة: <b dir="ltr">' + esc(S.room || "—") + "</b> · الوضع: " + (S.role === "parent" ? "ولي أمر" : "طفل") + "</p>" +
      '<button class="btn ghost" id="mNotify" type="button">تشغيل التنبيهات</button>' +
      '<button class="btn ghost" id="mLimits" type="button" style="margin-top:8px">إيه اللي بيشتغل وإيه اللي محتاج تطبيق أندرويد</button>' +
      '<button class="btn ghost" id="mSwitch" type="button" style="margin-top:8px">تغيير الوضع (ولي أمر / طفل)</button>' +
      '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">إغلاق</button>');
    $("mNotify").onclick = function () {
      if (window.Notification) Notification.requestPermission().then(function (p) { toast(p === "granted" ? "التنبيهات شغالة" : "التنبيهات مرفوضة"); });
    };
    $("mLimits").onclick = function () { limitsSheet(); };
    $("mSwitch").onclick = function () {
      S.role = null; save(); closeSheet(); route(true);
    };
  }
  function limitsSheet() {
    if (S.role === "child") {
      sheet("<h3>Ce qui marche aujourd'hui</h3>" +
        '<p class="sub">Version web (PWA), sans store.</p>' +
        '<ul class="limits">' +
          "<li>Position, batterie, état de la connexion et dernière activité, quand l'appli est ouverte.</li>" +
          "<li>SOS, bouton je vais bien / je ne vais pas bien, messages et notes vocales.</li>" +
          "<li>Photos seulement quand tu acceptes chaque demande.</li>" +
          "<li>Dès que tu arrêtes le partage, ton parent est prévenu.</li>" +
          "<li>Le suivi en arrière-plan et quand le téléphone est verrouillé demande l'application Android.</li>" +
        "</ul>" +
        '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">Fermer</button>');
      return;
    }
    sheet("<h3>إيه اللي بيشتغل دلوقتي</h3>" +
      '<p class="sub">نسخة ويب (PWA) — من غير متجر تطبيقات.</p>' +
      '<ul class="limits">' +
        "<li>✅ الموقع والبطارية وحالة الاتصال وآخر ظهور، والتطبيق مفتوح على جهاز الطفل.</li>" +
        "<li>✅ الخريطة لكل الأولاد، المسافة من ولي الأمر، تنبيه الوصول، استغاثة، أنا كويس/مش كويس.</li>" +
        "<li>✅ رسائل وصوتيات، وصور من الكاميرا أو الاستوديو بموافقة الطفل لكل طلب.</li>" +
        "<li>✅ تنبيه لولي الأمر لما الطفل يوقف المشاركة.</li>" +
        "<li>⚠️ وقت الشاشة هنا معناه وقت ما التطبيق مفتوح، مش وقت استخدام الموبايل كله.</li>" +
        "<li>❌ قايمة التطبيقات، مشاهدة الشاشة، قفل الموبايل، والمتابعة والتطبيق مقفول: دول محتاجين تطبيق أندرويد حقيقي (APK) بأذونات النظام.</li>" +
      "</ul>" +
      '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">تمام</button>');
  }
  window.__closeSheet = closeSheet;

  /* ---------------- routing ---------------- */
  function route(fresh) {
    if (!S.role) { show("view-start"); $("hdrTitle").textContent = "تطبيق العيلة"; return; }
    if (!S.room) S.room = rnd(6);
    if (S.role === "child" && !S.childId) S.childId = "c" + rnd(6);
    connect();
    if (S.role === "parent") {
      $("hdrTitle").textContent = "ولي الأمر";
      show("view-parent");
      initMap();
      setTimeout(function () { if (map) map.invalidateSize(); }, 250);
      renderHome(); renderKids(); renderThread("threadP");
      if (!fresh) parentIntro();
    } else {
      $("hdrTitle").textContent = "Enfant";
      if (!S.consent) { show("view-consent"); }
      else {
        show("view-child");
        renderChild();
        if (S.sharing) { startGeo(); publishState(true); }
      }
    }
    save();
  }
  function parentIntro() {
    var link = location.origin + location.pathname + "#room=" + S.room;
    sheet("<h3>كود العيلة: " + esc(S.room) + "</h3>" +
      '<p class="sub">ابعت اللينك ده لجهاز الطفل. هو اللي هيوافق على المشاركة.</p>' +
      '<div class="code">' + esc(S.room) + "</div>" +
      '<button class="btn primary" id="pShare" type="button" style="margin-top:12px">إرسال اللينك للطفل</button>' +
      '<button class="btn ghost" id="pCopy" type="button" style="margin-top:8px">نسخ اللينك</button>' +
      '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">تمام</button>');
    $("pShare").onclick = function () {
      if (navigator.share) navigator.share({ title: "تطبيق العيلة", text: "افتح اللينك ووافق على المشاركة", url: link });
      else { navigator.clipboard && navigator.clipboard.writeText(link); toast("اتنسخ اللينك"); }
    };
    $("pCopy").onclick = function () {
      if (navigator.clipboard) navigator.clipboard.writeText(link).then(function () { toast("اتنسخ"); });
    };
  }

  /* ---------------- wiring ---------------- */
  $("btnRoleParent").onclick = function () { S.role = "parent"; if (!S.room) S.room = rnd(6); save(); route(); };
  $("btnRoleChild").onclick = function () { S.role = "child"; save(); route(); };
  $("btnMenu").onclick = openMenu;

  $("btnAccept").onclick = function () {
    var nm = (prompt("Comment tu t'appelles ? (visible par ton parent)", S.name || "") || "").trim();
    S.name = nm || "Enfant";
    S.consent = true; S.sharing = true; save();
    if (window.AndroidBridge) { try { AndroidBridge.startSharing(S.room, S.childId, S.name); AndroidBridge.requestBackgroundLocation(); } catch (e) {} }
    route();
    setTimeout(function () { startGeo(); publishState(true); }, 400);
  };
  $("btnRefuse").onclick = function () {
    S.consent = false; S.sharing = false; save();
    sheet("<h3>Aucun partage</h3><p class=\"sub\">Sans ton accord, rien n'est partage. Tu peux fermer la page.</p>" +
      '<button class="btn ghost close" type="button" onclick="window.__closeSheet()">Fermer</button>');
  };
  $("btnStopShare").onclick = function () { setSharing(false); };
  $("btnStartShare").onclick = function () { setSharing(true); };
  $("btnFine").onclick = function () {
    S.status = "fine"; save();
    pub(topicEv(), { t: "ev", kind: "status", cid: S.childId, name: S.name, value: "fine", ts: Date.now() });
    publishState(true); toast("Envoyé : je vais bien");
  };
  $("btnNotFine").onclick = function () {
    S.status = "notfine"; save();
    pub(topicEv(), { t: "ev", kind: "status", cid: S.childId, name: S.name, value: "notfine", ts: Date.now() });
    publishState(true); toast("Envoyé à ton parent");
  };
  $("btnSosChild").onclick = function () {
    pub(topicEv(), { t: "ev", kind: "sos", cid: S.childId, name: S.name, ts: Date.now() });
    toast("SOS envoyé à ton parent");
    if (navigator.vibrate) { try { navigator.vibrate([200, 100, 200]); } catch (e) {} }
  };
  $("btnSosAck").onclick = $("btnSosAck2").onclick = function () { $("alertSos").classList.remove("on"); };
  $("btnStopAck").onclick = function () { $("alertStop").classList.remove("on"); };
  $("btnArriveAck").onclick = function () { $("alertArrive").classList.remove("on"); };
  $("btnHome").onclick = function () { locateParent(true); };
  $("btnFit").onclick = fitKids;

  function sendText(role) {
    var inp = $(role === "parent" ? "msgP" : "msgC");
    var v = (inp.value || "").trim();
    if (!v) return;
    var from = role === "parent" ? "الأب" : (S.name || "الطفل");
    pub(topicEv(), { t: "ev", kind: "msg", from: from, role: role, sid: myId(), text: v, ts: Date.now() });
    addMsg(from, v, role);
    inp.value = "";
  }
  $("btnSendP").onclick = function () { sendText("parent"); };
  $("btnSendC").onclick = function () { sendText("child"); };
  $("msgP").addEventListener("keydown", function (e) { if (e.key === "Enter") sendText("parent"); });
  $("msgC").addEventListener("keydown", function (e) { if (e.key === "Enter") sendText("child"); });
  $("btnVoiceP").onclick = toggleVoice;
  $("btnVoiceC").onclick = toggleVoice;

  window.addEventListener("online", function () { if (S.role === "child" && S.consent) publishState(); });
  window.addEventListener("offline", function () { if (S.role === "child" && S.consent) publishState(); });
  document.addEventListener("visibilitychange", function () {
    if (S.role === "child" && S.consent && S.sharing && document.visibilityState === "visible") publishState();
  });
  setInterval(function () { if (S.role === "child" && S.consent && S.sharing) publishState(); }, 15000);

  /* ---------------- boot ---------------- */
  load();
  var m = /[#&]room=([A-Za-z0-9]{4,12})/.exec(location.hash || "");
  if (m) { S.room = m[1].toUpperCase(); if (!S.role) S.role = "child"; save(); }
  route(true);

  if ("serviceWorker" in navigator) {
    navigator.serviceWorker.register("sw.js").catch(function () {});
  }
})();
