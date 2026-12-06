'use strict';

/* ===== storage-idb.js ===== */
// IndexedDB persistence layer for Shwe Wallet with automatic localStorage migration
const DB_NAME = 'ShweWalletDB';
const DB_VERSION = 1;
const STORE_NAME = 'kv_store';

let dbInstance = null;
const memoryCache = new Map();
let quotaFailKey = null;

function __setQuotaFailKey(key) {
  quotaFailKey = key;
}

function __getMemorySnapshot() {
  return Object.fromEntries(memoryCache.entries());
}

function openDB() {
  if (dbInstance) return Promise.resolve(dbInstance);
  if (typeof indexedDB === 'undefined') return Promise.resolve(null);
  return new Promise(resolve => {
    try {
      const req = indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains(STORE_NAME)) {
          db.createObjectStore(STORE_NAME);
        }
      };
      req.onsuccess = () => {
        dbInstance = req.result;
        dbInstance.onclose = () => { dbInstance = null; };
        resolve(dbInstance);
      };
      req.onerror = () => resolve(null);
      req.onblocked = () => resolve(null);
    } catch {
      resolve(null);
    }
  });
}

function idbGetAll(db) {
  return new Promise((resolve, reject) => {
    try {
      const tx = db.transaction(STORE_NAME, 'readonly');
      const store = tx.objectStore(STORE_NAME);
      const out = {};
      const req = store.openCursor();
      req.onsuccess = e => {
        const cursor = e.target.result;
        if (cursor) {
          out[String(cursor.key)] = cursor.value;
          cursor.continue();
        } else {
          resolve(out);
        }
      };
      req.onerror = () => reject(req.error || new Error('IndexedDB read error'));
    } catch (err) {
      reject(err);
    }
  });
}

function idbWriteEntries(db, entries) {
  return new Promise((resolve, reject) => {
    try {
      const tx = db.transaction(STORE_NAME, 'readwrite');
      const store = tx.objectStore(STORE_NAME);
      for (const [k, v] of entries) {
        if (v === undefined || v === null) store.delete(k);
        else store.put(v, k);
      }
      tx.oncomplete = () => resolve(true);
      tx.onerror = () => reject(tx.error || new Error('IndexedDB write error'));
      tx.onabort = () => reject(tx.error || new Error('IndexedDB transaction aborted'));
    } catch (err) {
      reject(err);
    }
  });
}

async function initStorage(keysToMigrate = []) {
  memoryCache.clear();
  const db = await openDB();
  let idbData = {};
  if (db) {
    try {
      idbData = await idbGetAll(db);
    } catch {
      idbData = {};
    }
  }
  for (const [k, v] of Object.entries(idbData)) {
    memoryCache.set(k, v);
  }

  const migrated = [];
  if (typeof localStorage !== 'undefined') {
    for (const k of keysToMigrate) {
      if (!memoryCache.has(k)) {
        try {
          const raw = localStorage.getItem(k);
          if (raw !== null) {
            let parsed;
            try { parsed = JSON.parse(raw); } catch { parsed = raw; }
            memoryCache.set(k, parsed);
            migrated.push([k, parsed]);
          }
        } catch {}
      }
    }
  }
  if (migrated.length && db) {
    try {
      await idbWriteEntries(db, migrated);
    } catch {}
  }
  return { engine: db ? 'IndexedDB' : 'MemoryFallback', migratedCount: migrated.length };
}

function getItemSync(key, fallback = null) {
  if (!memoryCache.has(key)) return fallback;
  const val = memoryCache.get(key);
  return val === undefined ? fallback : structuredCloneSafe(val);
}

function setItemSync(key, value) {
  if (quotaFailKey && key === quotaFailKey) {
    quotaFailKey = null;
    const err = new Error('Quota exhausted');
    err.name = 'QuotaExceededError';
    throw err;
  }
  const cloned = structuredCloneSafe(value);
  memoryCache.set(key, cloned);
  if (typeof localStorage !== 'undefined' && (key === 'financePro2Language' || key === 'financePro2PinHash' || key === 'financePro2BioId')) {
    try {
      if (cloned === null || cloned === undefined) localStorage.removeItem(key);
      else localStorage.setItem(key, typeof cloned === 'string' ? cloned : JSON.stringify(cloned));
    } catch {}
  }
  persistAsync([[key, cloned]]);
  return true;
}

function removeItemSync(key) {
  memoryCache.delete(key);
  if (typeof localStorage !== 'undefined') {
    try { localStorage.removeItem(key); } catch {}
  }
  persistAsync([[key, null]]);
}

function commitBundleSync(entries) {
  const previous = new Map(entries.map(([k]) => [k, memoryCache.has(k) ? memoryCache.get(k) : undefined]));
  try {
    for (const [k, v] of entries) {
      if (quotaFailKey && k === quotaFailKey) {
        quotaFailKey = null;
        const err = new Error('Quota exhausted');
        err.name = 'QuotaExceededError';
        throw err;
      }
      memoryCache.set(k, structuredCloneSafe(v));
    }
    persistAsync(entries.map(([k, v]) => [k, structuredCloneSafe(v)]));
    return true;
  } catch (err) {
    for (const [k, oldVal] of previous.entries()) {
      if (oldVal === undefined) memoryCache.delete(k);
      else memoryCache.set(k, oldVal);
    }
    throw err;
  }
}

let pendingQueue = Promise.resolve();
function persistAsync(entries) {
  pendingQueue = pendingQueue.then(async () => {
    const db = await openDB();
    if (!db) return;
    await idbWriteEntries(db, entries);
  }).catch(() => {});
  return pendingQueue;
}

function flushStorage() {
  return pendingQueue;
}

function structuredCloneSafe(val) {
  if (val === null || val === undefined || typeof val !== 'object') return val;
  if (typeof structuredClone === 'function') {
    try { return structuredClone(val); } catch {}
  }
  return JSON.parse(JSON.stringify(val));
}

/* ===== finance-core.js ===== */
// Pure helpers shared by the UI and automated tests. Amounts are MMK equivalents.
const DUPLICATE_WINDOW_MS = 5 * 60 * 1000;
const AUTO_LOCK_VALUES = [0, 30000, 60000, 300000];
const MAX_RECEIPT_CHARS = 150000;
const MAX_AUDIT_ENTRIES = 300;
const DEFAULT_ACCOUNT_ID = 'acc-main';

const validDate = value => {
  if (typeof value !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(value)) return false;
  const date = new Date(value + 'T00:00:00Z');
  return Number.isFinite(date.getTime()) && date.toISOString().slice(0, 10) === value;
};
const uid = prefix => prefix + '-' + (globalThis.crypto?.randomUUID?.() || Date.now() + '-' + Math.random().toString(36).slice(2));

function normalizeReceipt(receipt) {
  if (!receipt || typeof receipt !== 'object') return null;
  if (typeof receipt.data !== 'string' || receipt.data.length > MAX_RECEIPT_CHARS || !/^data:image\/jpeg;base64,[A-Za-z0-9+/]+={0,2}$/.test(receipt.data)) return null;
  return {
    data: receipt.data, name: String(receipt.name || 'receipt.jpg').slice(0, 120),
    width: Math.max(0, Number(receipt.width) || 0), height: Math.max(0, Number(receipt.height) || 0),
    bytes: Math.ceil((receipt.data.length - 'data:image/jpeg;base64,'.length) * 3 / 4)
  };
}

function findDuplicate(records, item, now = Date.now()) {
  return records.find(t => !t.deleted && String(t.id) !== String(item.id) &&
    t.date === item.date && t.category === item.category &&
    t.currency === item.currency && Number(t.amount) === Number(item.amount) &&
    now - Number(t.createdAt || t.updatedAt) >= 0 && now - Number(t.createdAt || t.updatedAt) <= DUPLICATE_WINDOW_MS);
}

function periodBounds(type, date, month) {
  if (type === 'day') return [date, date];
  if (type === 'week') {
    const d = new Date(date + 'T00:00:00Z');
    d.setUTCDate(d.getUTCDate() + (d.getUTCDay() === 0 ? -6 : 1 - d.getUTCDay()));
    const start = d.toISOString().slice(0, 10); d.setUTCDate(d.getUTCDate() + 6);
    return [start, d.toISOString().slice(0, 10)];
  }
  if (type === 'month' && month !== 'all') {
    const [year, m] = month.split('-').map(Number);
    return [month + '-01', new Date(Date.UTC(year, m, 0)).toISOString().slice(0, 10)];
  }
  return ['', ''];
}

function cashFlow(records, accounts, start = '', end = '') {
  const active = records.filter(t => !t.deleted && (t.type === 'income' || t.type === 'expense'));
  const inside = t => (!start || t.date >= start) && (!end || t.date <= end);
  let income = 0, expense = 0;
  const list = Array.isArray(accounts) && accounts.length ? accounts : [{ id: 'acc-cash', name: 'Cash', initBalance: 0 }];
  const map = new Map(list.map(a => [a.id, { id: a.id, name: a.name, opening: Number(a.initBalance) || 0, change: 0, closing: 0 }]));
  active.forEach(t => {
    const targetId = map.has(t.accountId) ? t.accountId : list[0].id;
    const row = map.get(targetId);
    const amount = Number(t.amount) * Number(t.rate);
    const signed = t.type === 'income' ? amount : -amount;
    if (start && t.date < start) row.opening += signed;
    else if (inside(t)) row.change += signed;
    if (inside(t)) {
      if (t.type === 'income') income += amount;
      else if (t.type === 'expense') expense += amount;
    }
  });
  const rows = [...map.values()].map(row => ({ ...row, closing: row.opening + row.change }));
  const net = income - expense;
  return { income, expense, net, savingsRate: income > 0 ? net / income * 100 : null, accounts: rows };
}

function normalizeDebt(value) {
  if (!value || typeof value !== 'object' || !value.id || !Number.isFinite(Number(value.amount)) || !(Number(value.amount) > 0)) return null;
  const amount = Number(value.amount);
  if (value.payments !== undefined && !Array.isArray(value.payments)) return null;
  const source = value.payments || [];
  if (source.some(p => !p || !p.id || !validDate(p.date) || !(Number(p.amount) > 0) || !Number.isFinite(Number(p.amount)))) return null;
  if (new Set(source.map(p => String(p.id))).size !== source.length) return null;
  const payments = source.map(p => ({
    id: String(p.id), date: p.date, amount: Number(p.amount), accountId: String(p.accountId || DEFAULT_ACCOUNT_ID),
    accountName: String(p.accountName || 'Shwe Wallet'), note: String(p.note || '').slice(0, 300),
    transactionId: p.transactionId ? String(p.transactionId) : '', createdAt: Number(p.createdAt) || 0
  }));
  const sum = payments.reduce((s, p) => s + p.amount, 0);
  const legacyPaid = value.legacyPaid !== undefined ? Number(value.legacyPaid) : Math.max(0, (Number(value.paid) || 0) - sum);
  if (!Number.isFinite(legacyPaid) || legacyPaid < 0 || legacyPaid + sum > amount + 0.000001) return null;
  const paid = Math.min(amount, legacyPaid + sum);
  return { id: String(value.id), type: value.type === 'receivable' ? 'receivable' : 'payable', person: String(value.person || ''), amount,
    paid, legacyPaid, dueDate: validDate(value.dueDate) ? value.dueDate : '', note: String(value.note || ''),
    payments, settled: amount - paid <= 0.000001 };
}

function addDebtPayment(debt, payment) {
  const d = normalizeDebt(debt);
  if (!d || !validDate(payment.date) || !Number.isFinite(payment.amount) || !(payment.amount > 0) || payment.amount > d.amount - d.paid + 0.000001) throw new Error('ပေးဆပ်ပမာဏ သို့မဟုတ် ရက်စွဲ မမှန်ပါ');
  return normalizeDebt({ ...d, payments: [...d.payments, payment] });
}

function normalizeGoal(value) {
  if (!value || typeof value !== 'object' || !value.id) return null;
  const target = Number(value.target);
  const saved = Math.max(0, Number(value.saved) || 0);
  if (!Number.isFinite(target) || !(target > 0) || !Number.isFinite(saved)) return null;
  const contributions = Array.isArray(value.contributions) ? value.contributions.filter(c => c && c.id && validDate(c.date) && Number(c.amount) > 0).map(c => ({
    id: String(c.id), date: c.date, amount: Number(c.amount), note: String(c.note || '').slice(0, 200)
  })) : [];
  return {
    id: String(value.id),
    title: String(value.title || '').slice(0, 120),
    target,
    saved,
    deadline: validDate(value.deadline) ? value.deadline : '',
    note: String(value.note || '').slice(0, 240),
    contributions,
    completed: saved >= target - 0.000001
  };
}

function addGoalContribution(goal, amount, date, note = '') {
  const g = normalizeGoal(goal);
  const amt = Number(amount);
  if (!g || !validDate(date) || !Number.isFinite(amt) || !(amt > 0)) {
    throw new Error('စုငွေပမာဏ သို့မဟုတ် ရက်စွဲ မမှန်ပါ');
  }
  const entry = { id: uid('goal-c'), date, amount: amt, note: String(note || '').slice(0, 200) };
  return normalizeGoal({ ...g, saved: g.saved + amt, contributions: [entry, ...g.contributions] });
}

function daysBetween(fromDate, toDate) {
  if (!validDate(fromDate) || !validDate(toDate)) return null;
  const a = Date.parse(fromDate + 'T00:00:00Z');
  const b = Date.parse(toDate + 'T00:00:00Z');
  return Math.round((b - a) / 86400000);
}

function evaluateBudgetAlerts(records, budgets, monthStr) {
  const monthExp = records.filter(t => !t.deleted && t.type === 'expense' && t.date.startsWith(monthStr));
  const spentByCat = {};
  monthExp.forEach(t => {
    spentByCat[t.category] = (spentByCat[t.category] || 0) + Number(t.amount) * Number(t.rate);
  });
  const alerts = [];
  for (const [cat, rawLimit] of Object.entries(budgets || {})) {
    const limit = Number(rawLimit);
    if (!(limit > 0)) continue;
    const spent = spentByCat[cat] || 0;
    const remaining = limit - spent;
    const pct = Math.round((spent / limit) * 100);
    if (spent > limit) {
      alerts.push({ category: cat, limit, spent, remaining, pct, level: 'over' });
    } else if (pct >= 80) {
      alerts.push({ category: cat, limit, spent, remaining, pct, level: 'warn' });
    }
  }
  return alerts.sort((a, b) => b.pct - a.pct);
}

function previousMonthStr(monthStr) {
  if (!/^\d{4}-\d{2}$/.test(monthStr)) return '';
  let [y, m] = monthStr.split('-').map(Number);
  m -= 1;
  if (m < 1) { m = 12; y -= 1; }
  return `${y}-${String(m).padStart(2, '0')}`;
}

function compareMonthlyExpenses(records, currentMonth) {
  const prevMonth = previousMonthStr(currentMonth);
  const activeExp = records.filter(t => !t.deleted && t.type === 'expense');
  const sumFor = m => activeExp.filter(t => t.date.startsWith(m)).reduce((s, t) => s + Number(t.amount) * Number(t.rate), 0);
  const currentTotal = sumFor(currentMonth);
  const previousTotal = prevMonth ? sumFor(prevMonth) : 0;
  const diff = currentTotal - previousTotal;
  const pctChange = previousTotal > 0 ? (diff / previousTotal) * 100 : null;

  const byCatCurrent = {}, byCatPrev = {};
  activeExp.filter(t => t.date.startsWith(currentMonth)).forEach(t => {
    byCatCurrent[t.category] = (byCatCurrent[t.category] || 0) + Number(t.amount) * Number(t.rate);
  });
  if (prevMonth) {
    activeExp.filter(t => t.date.startsWith(prevMonth)).forEach(t => {
      byCatPrev[t.category] = (byCatPrev[t.category] || 0) + Number(t.amount) * Number(t.rate);
    });
  }
  const cats = [...new Set([...Object.keys(byCatCurrent), ...Object.keys(byCatPrev)])];
  const categories = cats.map(cat => {
    const cur = byCatCurrent[cat] || 0;
    const prev = byCatPrev[cat] || 0;
    return { category: cat, current: cur, previous: prev, diff: cur - prev };
  }).sort((a, b) => b.current - a.current || b.previous - a.previous);

  return { currentMonth, previousMonth: prevMonth, currentTotal, previousTotal, diff, pctChange, categories };
}


function getDebtSchedule(debts, todayStr) {
  return (debts || [])
    .filter(d => !d.settled)
    .map(d => {
      const remaining = Math.max(0, d.amount - (d.paid || 0));
      const daysLeft = validDate(d.dueDate) ? daysBetween(todayStr, d.dueDate) : null;
      let status = 'upcoming';
      if (daysLeft !== null && daysLeft < 0) status = 'overdue';
      else if (daysLeft === 0) status = 'due_today';
      else if (daysLeft !== null && daysLeft <= 7) status = 'due_soon';
      return { ...d, remaining, daysLeft, status };
    })
    .sort((a, b) => {
      if (!a.dueDate && !b.dueDate) return 0;
      if (!a.dueDate) return 1;
      if (!b.dueDate) return -1;
      return a.dueDate.localeCompare(b.dueDate);
    });
}

function createAuditEntry(action, entityType, summary, details = '', timestamp = Date.now()) {
  return {
    id: uid('audit'),
    timestamp: Number(timestamp) || Date.now(),
    action: String(action || 'UPDATE'),
    entityType: String(entityType || 'system'),
    summary: String(summary || '').slice(0, 240),
    details: String(details || '').slice(0, 400)
  };
}

function persistBundle(storage, entries) {
  const previous = new Map(entries.map(([k]) => [k, storage.getItem(k)]));
  const written = [];
  try {
    for (const [key, value] of entries) { storage.setItem(key, JSON.stringify(value)); written.push(key); }
    return true;
  } catch (error) {
    for (const key of written.reverse()) {
      const old = previous.get(key);
      if (old === null) storage.removeItem(key); else storage.setItem(key, old);
    }
    throw error;
  }
}

/* ===== file-tools.js ===== */
const isNative = () => !!window.Capacitor?.isNativePlatform?.();

function getNativePlugin(name) {
  const capacitor = window.Capacitor;
  // Vanilla Capacitor 6 injects Plugins; registerPlugin comes from the separate core runtime.
  if (typeof capacitor?.registerPlugin === 'function') return capacitor.registerPlugin(name);
  const plugin = capacitor?.Plugins?.[name];
  if (!plugin) throw new Error(`Native plugin ${name} မတွေ့ပါ။ APK ကို ပြန် build လုပ်ပါ။`);
  return plugin;
}

function blobBase64(blob) {
  return new Promise((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result).split(',')[1]);
    reader.onerror = () => reject(new Error('ဖိုင် ဖတ်၍မရပါ'));
    reader.readAsDataURL(blob);
  });
}

async function saveToDownloadsFolder(blob, filename) {
  if (isNative() && window.Capacitor.getPlatform() === 'android') {
    // Do not silently fall back to blob links in Android WebView: they may not download.
    const plugin = getNativePlugin('IrisDownloads');
    const result = await plugin.saveFile({ base64: await blobBase64(blob), filename, mimeType: blob.type || 'application/octet-stream' });
    if (!result?.saved) throw new Error('ဖိုင်သိမ်းခြင်း မပြီးဆုံးပါ');
    return { ...result, method: 'native' };
  }
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url; a.download = filename; a.rel = 'noopener';
  document.body.appendChild(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 10000);
  // Browsers expose no reliable download-completion event. Never claim a confirmed save.
  return { saved: false, requested: true, method: 'browser', filename };
}

async function compressReceipt(file) {
  if (!file || !/^image\/(jpeg|png|webp|gif|bmp|heic|heif)$/i.test(file.type)) throw new Error('ဓာတ်ပုံဖိုင် (JPG/PNG/WebP) ကို ရွေးပါ');
  if (file.size > 25 * 1024 * 1024) throw new Error('မူရင်းဓာတ်ပုံသည် 25 MB ထက် မကြီးရပါ');
  const url = URL.createObjectURL(file);
  const image = new Image();
  try {
    await new Promise((resolve, reject) => { image.onload = resolve; image.onerror = () => reject(new Error('ဓာတ်ပုံကို ဖွင့်၍မရပါ။ JPG/PNG အဖြစ် ပြောင်းရွေးပါ')); image.src = url; });
    let side = 1200, quality = 0.72, data, width, height;
    const canvas = document.createElement('canvas');
    const context = canvas.getContext('2d');
    if (!context) throw new Error('ဓာတ်ပုံချုံ့ခြင်း မရပါ');
    for (let attempt = 0; attempt < 10; attempt++) {
      const scale = Math.min(1, side / Math.max(image.naturalWidth, image.naturalHeight));
      width = Math.max(1, Math.round(image.naturalWidth * scale)); height = Math.max(1, Math.round(image.naturalHeight * scale));
      canvas.width = width; canvas.height = height;
      context.fillStyle = '#fff'; context.fillRect(0, 0, width, height);
      context.drawImage(image, 0, 0, width, height);
      data = canvas.toDataURL('image/jpeg', quality);
      if (data.length <= Math.min(MAX_RECEIPT_CHARS, 110000)) break;
      if (quality > 0.48) quality -= 0.12; else side = Math.round(side * 0.8);
    }
    const receipt = normalizeReceipt({ data, name: file.name, width, height });
    if (!receipt) throw new Error('ဓာတ်ပုံကို သေးငယ်အောင် ချုံ့၍မရပါ');
    return receipt;
  } finally { image.src = ''; URL.revokeObjectURL(url); }
}

/* ===== i18n.js ===== */
/*
 * Iris bilingual UI helpers (Burmese <-> English).
 *
 * Localization is deliberately presentation-only: translation changes rendered text
 * and UI attributes, never transaction/account/budget/debt/backup data or form values.
 * App-defined fixed categories may be localized in the rendered DOM only; their
 * underlying option values and localStorage keys/values remain unchanged.
 */

const LANGUAGE_KEY = 'financePro2Language';
const LANGUAGES = new Set(['my', 'en']);

// Myanmar (Burmese) phrase -> English. Phrases include static HTML UI, dynamic
// render labels, feedback, validation, security, export, and encrypted backup UI.
const MY_TO_EN = [
  ['အကောင့် (ကိုယ်တိုင်ရေးထည့်နိုင်သည်)', 'Account (type your own)'],
  ['ဥပမာ - KPay / Wave / Bank Card / Bank Acc', 'e.g. KPay / Wave / Bank Card / Bank Acc'],
  ['ဥပမာ - KPay / Wave / Bank Card', 'e.g. KPay / Wave / Bank Card'],
  ['ငွေစာရင်း အကောင့်များ စီမံရန် (KPay / Wave / Bank)', 'Manage Accounts (KPay / Wave / Bank)'],
  ['ဝင်ငွေ/ထွက်ငွေ စာရင်းသွင်းရာတွင် အကောင့်အမည်ကို တိုက်ရိုက်ရေးထည့်နိုင်သလို ဤနေရာမှလည်း အကောင့်အသစ်ထည့်ခြင်း၊ ပြင်ခြင်း၊ ဖျက်ခြင်း ပြုလုပ်နိုင်ပါသည်။', 'Type any account name directly when recording entries, or add, edit, and delete accounts here.'],
  ['မိုဘိုင်းပိုက်ဆံအိတ် (KPay / Wave)', 'Mobile Wallet (KPay / Wave)'],
  ['+ ဇယားကွက်ထည့်မည်', '+ Add Row'],
  ['ကာလအစ / ကနဦးလက်ကျန် (ကျပ်)', 'Opening / Initial Balance (MMK)'],
  ['ဇယားကွက် သိမ်းမည်', 'Save Row'],
  ['ဇယားကွက် ပြင်ဆင်ချက် သိမ်းမည်', 'Update Row'],
  ['ပိတ်မည်', 'Close'],
  ['ပြင်/ဖျက်', 'Edit/Del'],
  ['ဇယားကွက်အသစ် တိုးထည့်ခြင်း၊ ပြင်ဆင်ခြင်းနှင့် လစဉ် အကောင့်အလိုက် ငွေဝင်/ထွက်/လက်ကျန်များကို အသေးစိတ် ကြည့်ရှုနိုင်ပါသည်။', 'Add or edit account rows directly and view monthly opening, net change, and closing balances.'],
  ['အကောင့်အမည် ရေးထည့်ပါ', 'Please enter an account name'],

  ['ပြင်ဆင်မှု မှတ်တမ်း', 'Audit History'],
  ['စုငွေပန်းတိုင် အသစ်', 'New Saving Goal'],
  ['အကောင့်စီးဆင်းမှု လရွေးရန်', 'Select month for account flow'],
  ['ဘတ်ဂျက်', 'Budget'],
  ['လက်ကျန်:', 'Balance:'],
  ['ဤစုငွေပန်းတိုင်ကို ဖျက်မလား။', 'Delete this saving goal?'],
  ['Budget ကျော်လွန်နေပါပြီ', 'Budget exceeded'],
  ['နေပါပြီ', ''],
  ['ရက်)', 'days)'],
  ['ခု)', 'items)'],
  ['ဖျက်သည်:', 'Deleted:'],
  ['သတ်မှတ်သည်:', 'Set:'],
  ['စုငွေထည့်သည်:', 'Added savings:'],
  ['စုစုပေါင်း:', 'Total:'],
  ['Encrypted Backup ဖိုင် ထုတ်ယူသည်', 'Exported encrypted backup file'],
  ['Backup ဖိုင်မှ', 'From backup file:'],
  ['ပြန်ထည့်သည်', 'restored'],
  ['PIN Lock သတ်မှတ်သည်', 'PIN lock enabled'],
  ['PIN Lock ပိတ်လိုက်သည်', 'PIN lock disabled'],
  ['localStorage မှ IndexedDB သို့ ဒေတာ', 'Migrated data from localStorage to IndexedDB:'],
  ['မျိုး ပြောင်းရွှေ့ပြီးသည်', 'items migrated'],

  ['ငွေစာရင်း အကောင့်များ စီမံရန်', 'Manage Payment Accounts'],
  ['Cash၊ KBZPay၊ Wave Pay၊ Bank Card နှင့် Bank Account များကို စိတ်ကြိုက် ထည့်သွင်းပြင်ဆင်နိုင်ပါသည်။', 'Add, edit, or remove Cash, KBZPay, Wave Pay, Bank Cards, and Bank Accounts.'],
  ['ဥပမာ - KBZPay / Cash / AYA Bank', 'e.g. KBZPay / Cash / AYA Bank'],
  ['အကောင့် အမျိုးအစား', 'Account type'],
  ['ငွေသား (Cash)', 'Cash'],
  ['မိုဘိုင်းပိုက်ဆံအိတ် (Wallet)', 'Mobile Wallet'],
  ['ဘဏ်ကတ် (Bank Card)', 'Bank Card'],
  ['ဘဏ်အကောင့် (Bank Account)', 'Bank Account'],
  ['ကနဦး လက်ကျန်ငွေ (ကျပ်)', 'Opening balance (MMK)'],
  ['အကောင့် သိမ်းမည်', 'Save account'],
  ['အကောင့် ပြင်ဆင်ချက် သိမ်းမည်', 'Update account'],
  ['အကောင့် သိမ်းပြီးပါပြီ', 'Account saved'],
  ['အကောင့် ပြင်ပြီးပါပြီ', 'Account updated'],
  ['အကောင့် ဖျက်ပြီးပါပြီ', 'Account deleted'],
  ['ဤအကောင့်ကို ဖျက်မလား။', 'Delete this account?'],
  ['အနည်းဆုံး အကောင့် ၁ ခု ရှိရပါမည်', 'At least one account is required'],
  ['တူညီသော အကောင့်အမည် ရှိနေပါသည်', 'An account with this name already exists'],
  ['ရွှေပိုက်ဆံအိတ် — အသုံးစာရင်း', 'Shwe Wallet — Finance Tracker'],
  ['ရွှေပိုက်ဆံအိတ် အမှတ်တံဆိပ်', 'Shwe Wallet Logo'],
  ['ရွှေပိုက်ဆံအိတ်', 'Shwe Wallet'],
  ['အက်ပ်ကိုဖွင့်ရန် လျှို့ဝှက်နံပါတ် ထည့်ပါ', 'Enter PIN to unlock the app'],
  ['လျှို့ဝှက်နံပါတ် အသစ် (၄–၈ လုံး)', 'New PIN (4–8 digits)'],
  ['လျှို့ဝှက်နံပါတ် သတ်မှတ်မည်', 'Set PIN'],
  ['လျှို့ဝှက်နံပါတ် ပိတ်မည်', 'Disable PIN'],
  ['လျှို့ဝှက်နံပါတ်နှင့် လက်ဗွေလုံခြုံရေး', 'PIN & Biometric Security'],
  ['လက်ဗွေ / မျက်နှာ လုံခြုံရေး ထည့်မည်', 'Set up Fingerprint / Face ID'],
  ['အလိုအလျောက် လော့ခ်ချမည့် အချိန်', 'Auto-lock timer'],
  ['ချက်ချင်း (အက်ပ်မှ ထွက်လျှင်)', 'Immediately (when leaving app)'],
  ['၅ မိနစ်', '5 minutes'],
  ['လျှို့ဝှက်နံပါတ် ရှိမှ အလုပ်လုပ်သည်။ အက်ပ်ကို မသုံးဘဲထားသည့်အချိန် သို့မဟုတ် နောက်ခံသို့ပို့ထားသည့်အချိန် သတ်မှတ်ချက်ပြည့်လျှင် လော့ခ်ဖြစ်မည်။ လျှို့ဝှက်နံပါတ် မေ့လျှင် ပြန်ယူ၍မရပါ။', 'Requires a PIN. The app will lock automatically after the set idle or background duration. Forgotten PINs cannot be recovered.'],
  ['လျှို့ဝှက်နံပါတ်', 'PIN'],
  ['စုစုပေါင်း လက်ကျန်ငွေ (ကျပ်)', 'Total Balance (MMK)'],
  ['အမျိုးအစားခွဲ အားလုံး', 'All categories'],
  ['အမျိုးအစားခွဲ', 'Category'],
  ['ဥပမာ - လစာ / ထမင်းဆိုင်', 'e.g. Salary / Restaurant'],
  ['ဖုန်းမှ ဓာတ်ပုံရွေးပါ။ သေးငယ်သော ဓာတ်ပုံအဖြစ် ချုံ့သိမ်းပေးမည်။ မူရင်းဓာတ်ပုံ မပြောင်းပါ။', 'Choose a photo from your device. It will be compressed into a small image without altering the original.'],
  ['မှတ်တမ်း & စီမံ', 'Records & Plan'],
  ['ပြန်စရန်', 'Reset'],
  ['↩ ပြန်ယူ', '↩ Undo'],
  ['စာရင်းဇယားဖိုင်', 'CSV File'],
  ['အိတ်ဆဲလ်', 'Excel'],
  ['မတော်တဆ ဖျက်မိသော စာရင်းများကို ဤနေရာမှ ပြန်လည်ရယူနိုင်ပါသည်။', 'Accidentally deleted entries can be restored from here.'],
  ['ဖျက်ထားသော စာရင်းမရှိပါ', 'No deleted entries'],
  ['ဖျက်ထားသော စာရင်းကို ပြန်ယူပြီးပါပြီ', 'Deleted entry restored'],
  ['လစဉ် ဘတ်ဂျက် သတ်မှတ်ရန်', 'Set Monthly Budget'],
  ['ကန့်သတ်ပမာဏ (ကျပ်)', 'Limit amount (MMK)'],
  ['ဘတ်ဂျက် သိမ်းမည်', 'Save Budget'],
  ['ယခုလ ဘတ်ဂျက် အခြေအနေ', 'This Month Budget Status'],
  ['ဥပမာ - အရေးပေါ်ရန်ပုံငွေ / ဖုန်းဝယ်ရန်', 'e.g. Emergency Fund / Buy Phone'],
  ['ရည်မှန်းပမာဏ (ကျပ်)', 'Target amount (MMK)'],
  ['ကနဦး စုပြီးငွေ (ကျပ်)', 'Initial saved amount (MMK)'],
  ['ငွေပမာဏ (ကျပ်)', 'Amount (MMK)'],
  ['ထည့်မည့်ပမာဏ (ကျပ်)', 'Amount to add (MMK)'],
  ['စုငွေ ထည့်မည်', 'Add Savings'],
  ['မထည့်တော့ပါ', 'Cancel'],
  ['အကြွေးဆပ်ရန် အချိန်ဇယား', 'Debt Repayment Schedule'],
  ['ပေးဆပ်ရန် ကျန်ရှိသော အကြွေးမရှိပါ', 'No pending debts to repay'],
  ['အစီရင်ခံစာ ဖိုင်ထုတ်မည်', 'Export PDF Report'],
  ['အိတ်ဆဲလ်ဖိုင် ထုတ်မည်', 'Export Excel File'],
  ['ရွေးချယ်ထားသော ကာလအတွက် အစီရင်ခံစာနှင့် အိတ်ဆဲလ်ဖိုင် တိုက်ရိုက်ထုတ်ယူနိုင်ပါသည်။', 'Export PDF reports and Excel spreadsheets directly for the selected period.'],
  ['အသုံးစရိတ် အမျိုးအစားခွဲ အလိုက်', 'Expenses by Category'],
  ['အထက်ပါ လရွေးချယ်မှုမှ မည်သည့်လတွင် မည်သည့်အကောင့်၌ ငွေမည်မျှ ဝင်/ထွက်/ကျန်ရှိသည်ကို လစဉ် အသေးစိတ် ပြန်ကြည့်နိုင်ပါသည်။', 'Select a month above to view opening, net change, and closing balances for each account.'],
  ['ကာလအားလုံး စုစုပေါင်းစာရင်း', 'All-time summary across all accounts'],
  ['အတွက် အကောင့်အလိုက် အစ/ပြောင်းလဲ/အဆုံး လက်ကျန်', 'opening, change, and closing balances by account'],
  ['ဘာသာစကား ရွေးချယ်ရန်', 'Select language'],
  ['ဘာသာစကား', 'Language'],
  ['အရောင်ပုံစံ', 'Color Theme'],
  ['☀ အလင်း', '☀ Light'],
  ['📖 စာဖတ်ပုံစံ', '📖 Reading'],
  ['🌙 အမှောင်', '🌙 Dark'],
  ['စာလုံးအရွယ်အစား', 'Font Size'],
  ['အသေး', 'Small'],
  ['အကြီး', 'Large'],
  ['အရန်သိမ်းခြင်းနှင့် ပြန်ယူခြင်း', 'Backup & Restore'],
  ['အရန်သိမ်း စကားဝှက် (အနည်းဆုံး ၈ လုံး)', 'Backup password (min 8 chars)'],
  ['စကားဝှက် ထပ်ထည့်ပါ', 'Confirm password'],
  ['စကားဝှက်ဖြင့် ကာကွယ်ပြီး အရန်ဖိုင်သိမ်းမည်', 'Encrypt & Save Backup'],
  ['ပြန်ယူရန် စကားဝှက် (ကာကွယ်ထားသော အရန်ဖိုင်အတွက်)', 'Restore password (for encrypted backup)'],
  ['အရန်ဖိုင် ပြန်ထည့်မည်', 'Restore Backup File'],
  ['အရန်ဖိုင်ကို အဆင့်မြင့် လုံခြုံရေးစနစ်ဖြင့် ကာကွယ်သိမ်းဆည်းသည်။ ပြန်ယူရန် တူညီသော စကားဝှက် လိုအပ်သည်။ စကားဝှက် မေ့ပါက ပြန်ဖွင့်၍မရပါ။ ဖုန်း၏ ဒေါင်းလုဒ်ဖိုင်တွဲထဲသို့ သိမ်းဆည်းပေးမည်။', 'Backups are encrypted with strong security. The same password is required to restore and cannot be recovered if lost. Saved to your Downloads folder.'],
  ['ပြေစာကြည့်', 'Receipt'],
  ['ယခင်လတွင် အသုံးစရိတ် မှတ်တမ်းမရှိပါ။ ယခုလ စုစုပေါင်း', 'No expenses recorded last month. This month total:'],
  ['သုံးစွဲထားပါသည်။', 'spent.'],
  ['နှိုင်းယှဉ်ရန် အသုံးစရိတ် မှတ်တမ်း မရှိသေးပါ။', 'No expense records to compare yet.'],
  ['ယခင်လထက်', 'Compared to last month:'],
  ['ပိုမိုသုံးစွဲထားပါသည်။', 'more spent.'],
  ['လျှော့ချနိုင်ခဲ့ပါသည်။', 'less spent.'],
  ['ယခင်လနှင့် အသုံးစရိတ် တူညီနေပါသည်။', 'Spending is identical to last month.'],
  ['ယခင်လ', 'Previous Month'],
  ['ယခုလ', 'Current Month'],
  ['လိုအပ်ငွေ:', 'Remaining:'],
  ['ရည်မှန်းချက် ပြည့်မြောက်ပါပြီ!', 'Goal achieved!'],
  ['ယနေ့ကျသင့်', 'Due today'],
  ['ရက်ကျန်', 'days left'],
  ['မသတ်မှတ်', 'Not set'],
  ['အကြွေးဆပ်မှတ်တမ်း', 'Debt repayment'],
  ['ကြိမ်', 'times'],
  ['ကျော်လွန်ငွေ:', 'Over budget by:'],
  ['Budget ကျန်ငွေ:', 'Remaining budget:'],
  ['ဝင်ငွေ ထွက်ငွေ စုငွေနှင့် ဘတ်ဂျက် စာရင်း', 'Income, Expense, Savings & Budget Tracker'],
  ['ပြင်ဆင်သည်:', 'Edited:'],
  ['ဖျက်လိုက်သည်:', 'Deleted:'],
  ['ပြန်ယူလိုက်သည်:', 'Restored:'],
  ['စာရင်းသစ်:', 'New entry:'],
  ['အကောင့်အသစ် ထည့်သည်:', 'Added account:'],
  ['အကောင့် ပြင်ဆင်သည်:', 'Updated account:'],
  ['အကောင့် ဖျက်သည်:', 'Deleted account:'],
  ['ယခင်:', 'Previous:'],
  ['အသစ်:', 'New:'],
  ['လက်ရှိ:', 'Current:'],
  ['ရည်မှန်း:', 'Target:'],
  ['သိမ်း၍မရပါ:', 'Unable to save:'],
  ['Restore ပြီးပါပြီ', 'Restore completed'],
  ['စုငွေထည့်ပြီးပါပြီ', 'Savings added'],
  ['စုငွေပန်းတိုင် ပြည့်မြောက်ပါပြီ!', 'Saving goal achieved!'],
  ['အကြွေးစာရင်း သိမ်းပြီးပါပြီ', 'Debt record saved'],
  ['ပေးဆပ်မှတ်တမ်း သိမ်းပြီးပါပြီ', 'Payment record saved'],
  ['Budget သိမ်းပြီးပါပြီ', 'Budget saved'],
  ['ကျော်', 'over'],
  ['သုံးပြီးပါပြီ', 'used'],
  ['သုံးပြီး', 'used'],
  ['ပိုသုံးထား', 'over limit'],

  ['မြင်ကွင်းနှင့် စာလုံးအရွယ်အစား', 'Appearance & Font Size'],
  ['အရောင်ပုံစံ (Theme)', 'Color Theme'],
  ['☀ အလင်း (Light)', '☀ Light Mode'],
  ['🌙 အမှောင် (Dark)', '🌙 Dark Mode'],
  ['စာလုံးအရွယ်အစား (Font Size)', 'Font Size'],
  ['အကြီးဆုံး', 'Extra Large'],
  ['ပုံမှန်', 'Normal'],
  ['သေး', 'Small'],
  ['ကြီး', 'Large'],
  ['ပြင်ဆင်မှု မှတ်တမ်း မရှိသေးပါ', 'No audit history yet'],
  ['စာရင်းပြင်ဆင်ခြင်း၊ ဖျက်ခြင်း၊ ပြန်ယူခြင်းနှင့် အရေးကြီးပြောင်းလဲမှုများကို အလိုအလျောက် မှတ်တမ်းတင်ထားပါသည်။', 'Edits, deletions, restores, and key security changes are recorded automatically.'],
  ['IndexedDB စနစ်ဖြင့် သိမ်းဆည်းထားပါသည်။', 'Stored securely using IndexedDB.'],
  ['စာရင်းဖျက်ပြီးပါပြီ', 'Entry deleted'],
  ['↩ ပြန်ယူမည် (Undo)', '↩ Undo'],
  ['စာရင်း ပြန်ယူပြီးပါပြီ', 'Entry restored'],
  ['Budget ကျော်လွန်', 'Budget exceeded'],
  ['Budget သတိပေးချက်', 'Budget alert'],
  ['သုံးပြီး · ကျန်ငွေ', 'used · Remaining'],
  ['အကြွေး Schedule', 'Debt schedule'],
  ['ယနေ့ဆပ်ရမည်', 'Due today'],
  ['ရက်လွန်', 'days overdue'],
  ['ရက်အလို', 'days left'],
  ['စစ်မည်', 'Check'],
  ['ဆပ်ရန်', 'Pay'],
  ['ကြည့်မည်', 'View'],
  ['ပြင်ဆင်မှု မှတ်တမ်း ဖျက်မည်', 'Clear audit history'],
  ['ရည်မှန်းချက် ပြည့်မြောက်ပြီး ✓', 'Goal completed ✓'],
  ['ရည်မှန်းရက်:', 'Target date:'],
  ['စုပြီး:', 'Saved:'],
  ['ပန်းတိုင်:', 'Target:'],
  ['အကြွေးပမာဏ ပြည့်အောင် ထည့်ပြီးဖြစ်ပါသည်', 'Goal target reached'],
  ['စုငွေပန်းတိုင် ဖျက်မလား။', 'Delete this saving goal?'],
  ['ထည့်မည့် စုငွေပမာဏ (MMK)', 'Amount to add (MMK)'],
  ['ယခင်လထက် ပိုသုံးထားသည်', 'spent more than previous month'],
  ['ယခင်လထက် လျော့သုံးထားသည်', 'spent less than previous month'],
  ['ယခင်လနှင့် အတူတူဖြစ်သည်', 'same as previous month'],
  ['ပိုသုံး', 'more'],
  ['လျော့သုံး', 'less'],
  ['မြင်ကွင်းပုံစံ ပြောင်းပြီးပါပြီ', 'Theme updated'],
  ['စာလုံးအရွယ်အစား ပြောင်းပြီးပါပြီ', 'Font size updated'],
  ['သတိပေးချက်များ', 'Alerts & Reminders'],
  ['စုငွေပန်းတိုင်', 'Saving Goals'],
  ['စုငွေပန်းတိုင် အသစ် (Saving Goal)', 'New Saving Goal'],
  ['ပန်းတိုင်အမည်', 'Goal title'],
  ['ရည်မှန်းပမာဏ (MMK)', 'Target amount (MMK)'],
  ['ကနဦး စုပြီးငွေ (MMK)', 'Initial saved amount (MMK)'],
  ['ရည်မှန်းရက်စွဲ (မဖြည့်လည်းရ)', 'Target date (optional)'],
  ['စုငွေပန်းတိုင် သိမ်းမည်', 'Save goal'],
  ['စုငွေပန်းတိုင်များ', 'Saving goals'],
  ['စုငွေထည့်မည်', 'Add savings'],
  ['စုငွေပန်းတိုင် သတ်မှတ်ထားခြင်း မရှိသေးပါ', 'No saving goals yet'],
  ['အကြွေးဆပ်ရန် အချိန်ဇယား (Schedule)', 'Debt repayment schedule'],
  ['လစဉ် အသုံးစရိတ် နှိုင်းယှဉ်ချက်', 'Monthly expense comparison'],
  ['ယခင်လ ထွက်ငွေ', 'Previous month expense'],
  ['ရွေးထားသောလ ထွက်ငွေ', 'Selected month expense'],
  ['ပြင်ဆင်မှု မှတ်တမ်း (Audit History)', 'Audit history'],
  ['ဖျက်ထားသော စာရင်းများ ပြန်ယူရန်', 'Restore deleted entries'],
  ['ပြန်ယူမည်', 'Restore'],
  ['ပြင်ဆင်မှု မှတ်တမ်း မရှိသေးပါ', 'No audit history yet'],
  ['Shwe Wallet — အသုံးစာရင်း အစီရင်ခံစာ', 'Shwe Wallet — Finance Report'],
  ['စုစုပေါင်း လက်ကျန်ငွေ', 'Total balance'],
  ['စုစုပေါင်း ဝင်ငွေ', 'Total income'],
  ['စုစုပေါင်း ထွက်ငွေ', 'Total expenses'],
  ['အသားတင် ငွေစီးဆင်းမှု', 'Net cash flow'],
  ['အသားတင် လက်ကျန်', 'Net balance'],
  ['အကောင့်အလိုက် ငွေစီးဆင်းမှု', 'Cash flow by account'],
  ['အသုံးစရိတ် Category အလိုက်', 'Expenses by category'],
  ['လစဉ် Budget သတ်မှတ်ရန်', 'Set monthly budget'],
  ['ယခုလ Budget အခြေအနေ', 'This month’s budget status'],
  ['လူ / အဖွဲ့အစည်း အမည်', 'Person / organization name'],
  ['အကြွေးစာရင်း အသစ်', 'New debt record'],
  ['အကြွေးစာရင်း သိမ်းမည်', 'Save debt record'],
  ['အကြွေး မှတ်တမ်းများ', 'Debt records'],
  ['ထပ်တလဲလဲ စာရင်း သတ်မှတ်ရန်', 'Set up a recurring entry'],
  ['ထပ်တလဲလဲစာရင်း သိမ်းမည်', 'Save recurring entry'],
  ['ထပ်တလဲလဲ စာရင်းမရှိသေးပါ', 'No recurring entries yet'],
  ['ထပ်တလဲလဲစာရင်း မရှိသေးပါ', 'No recurring entries yet'],
  ['သတ်မှတ်ထားသော စာရင်းများ', 'Scheduled entries'],
  ['အလိုအလျောက် စာရင်းသွင်းပေးမည်', 'will be added automatically'],
  ['အကြွေးဆပ်မှုနှင့် ချိတ်ထားသောစာရင်းဖြစ်၍ ငွေပမာဏ မပြင်နိုင်ပါ။ Payment History ကို စစ်ပါ။', 'This entry is linked to a debt payment and its amount cannot be edited. Check Payment History.'],
  ['ငွေလွှဲမည့် အကောင့်နှင့် လက်ခံမည့် အကောင့် မတူရပါ', 'The source and destination accounts must be different'],
  ['ငွေပမာဏ၊ လဲနှုန်း၊ ရက်စွဲ မှန်ကန်စွာဖြည့်ပါ', 'Enter a valid amount, exchange rate, and date'],
  ['တူညီတဲ့ စာရင်းရှိနေပါတယ်၊ ထပ်ထည့်မလား။', 'A matching entry already exists. Add it anyway?'],
  ['ဖုန်းတွင် သိမ်း၍မရပါ။ Storage ပြည့်နေခြင်း ရှိမရှိ စစ်ပါ။', 'Unable to save on this device. Check whether storage is full.'],
  ['ဖုန်းမှ ဓာတ်ပုံရွေးပါ။ သေးငယ်သော JPEG အဖြစ် ချုံ့သိမ်းပေးမည်။ မူရင်းဓာတ်ပုံ မပြောင်းပါ။', 'Choose a photo from your device. It will be compressed and saved as a small JPEG. The original photo will not be changed.'],
  ['ဘောက်ချာ / ပြေစာဓာတ်ပုံ (မဖြည့်လည်းရ)', 'Receipt photo (optional)'],
  ['ပြေစာဓာတ်ပုံ နမူနာ', 'Receipt photo preview'],
  ['သိမ်းထားသော ပြေစာဓာတ်ပုံ', 'Saved receipt photo'],
  ['ပြေစာဓာတ်ပုံ', 'Receipt photo'],
  ['ဓာတ်ပုံချုံ့ပြီးသည်အထိ ခဏစောင့်ပါ', 'Please wait while the photo is compressed'],
  ['ဓာတ်ပုံချုံ့နေပါသည်…', 'Compressing photo…'],
  ['ဤဖုန်းတွင် လုံခြုံသော encryption မရနိုင်ပါ', 'Secure encryption is not available on this device'],
  ['ဤဖုန်းတွင် လုံခြုံသော decryption မရနိုင်ပါ', 'Secure decryption is not available on this device'],
  ['Encrypted backup ဖိုင်ပုံစံ မမှန်ပါ', 'Invalid encrypted backup file format'],
  ['Encrypted backup ကို ပြန်ဖွင့်ရန် password ထည့်ပါ', 'Enter the password to decrypt the encrypted backup'],
  ['Password မှားနေသည် သို့မဟုတ် backup ဖိုင် ပျက်စီး/ပြုပြင်ထားသည်', 'Incorrect password or the backup file is damaged/modified'],
  ['Backup password ကို အနည်းဆုံး ၈ လုံး ထည့်ပါ', 'Enter a backup password of at least 8 characters'],
  ['Password နှစ်ခု မတူပါ', 'The passwords do not match'],
  ['Backup ပြုလုပ်၍မရပါ', 'Unable to create backup'],
  ['Backup ပြန်ထည့်၍မရပါ', 'Unable to restore backup'],
  ['Backup ဖိုင်သည် 30 MB ထက် မကြီးရပါ', 'Backup file must not exceed 30 MB'],
  ['transactions စာရင်း မပါပါ', 'The transactions list is missing'],
  ['ပြေစာဓာတ်ပုံ အချက်အလက် မမှန်ပါ', 'Invalid receipt photo data'],
  ['အကောင့်စာရင်း မမှန်ပါ', 'Invalid account list'],
  ['အကြွေးစာရင်း မမှန်ပါ', 'Invalid debt list'],
  ['အကြွေးဆပ်မှု မှတ်တမ်း မမှန်ပါ', 'Invalid debt payment record'],
  ['ထပ်တလဲလဲစာရင်း မမှန်ပါ', 'Invalid recurring entry'],
  ['Budget မမှန်ပါ', 'Invalid budget'],
  ['စာရင်းအချို့ မမှန်ပါ', 'Some entries are invalid'],
  ['ပြေစာဓာတ်ပုံနှင့် ဆက်တင်များကို ပေါင်းထည့်မည်။ လက်ရှိစာရင်း မဖျက်ပါ။ ဆက်လုပ်မလား။', 'receipt photos and settings will be merged. Current entries will not be deleted. Continue?'],
  ['ယခင်ဆပ်ပြီးငွေနှင့် ရက်စွဲပါ payment history တို့ကို တိတိကျကျ ပေါင်း၍မရပါ။ လက်ရှိစာရင်း မပြောင်းပါ။ အကြွေးတစ်ခုချင်းစီ စစ်ဆေးပါ။', 'Legacy paid totals and dated payment histories cannot be merged exactly. Current data is unchanged. Review each debt individually.'],
  ['အကြွေးဆပ်မှု မှတ်တမ်းများ ပေါင်း၍မရပါ', 'Unable to merge debt payment records'],
  ['ထပ်တလဲလဲစာရင်း သိမ်း၍မရပါ', 'Unable to save recurring entry'],
  ['စာရင်းရှိနေသော အကောင့်ကို ဖျက်၍မရပါ။ စာရင်းနှင့် recurring များကို အရင်ပြင်ပါ။', 'Cannot delete an account that is in use. Reassign its entries and recurring items first.'],
  ['ဖိုင်သိမ်းပြီးပါပြီ', 'File saved'],
  ['Download စတင်ပေးထားပါသည်။ ဖုန်း၏ Downloads ကို စစ်ပါ။', 'Download started. Check your device’s Downloads folder.'],
  ['ဖိုင်သိမ်းခြင်း ပယ်ဖျက်ထားပါသည်', 'File save was cancelled'],
  ['ဖိုင်သိမ်း၍မရပါ', 'Unable to save file'],
  ['Excel ထုတ်ရန် အင်တာနက် ခေတ္တဖွင့်ပြီး App ကို ပြန်ဖွင့်ပေးပါ', 'Temporarily connect to the internet and reopen the app to export Excel'],
  ['PDF ထုတ်ရန် အင်တာနက် ခေတ္တဖွင့်ပြီး App ကို ပြန်ဖွင့်ပေးပါ', 'Temporarily connect to the internet and reopen the app to export PDF'],
  ['PDF ပြင်ဆင်နေပါသည်...', 'Preparing PDF...'],
  ['PDF ထုတ်ရာတွင် အဆင်မပြေပါ', 'Unable to generate PDF'],
  ['PDF ထုတ်မည်', 'Export PDF'],
  ['PDF နှင့် Excel ဖိုင် တိုက်ရိုက်ထုတ်ယူနိုင်ပါသည်။', 'PDF and Excel files can be exported directly.'],
  ['ရွေးချယ်ထားသော ကာလအတွက်', 'for the selected period'],
  ['Backup ကို PBKDF2-SHA256 နှင့် AES-256-GCM ဖြင့် ကာကွယ်သိမ်းဆည်းသည်။', 'Backups are protected using PBKDF2-SHA256 and AES-256-GCM.'],
  ['Restore အတွက် တူညီသော password လိုအပ်သည်။', 'The same password is required to restore.'],
  ['Password မေ့ပါက ပြန်ဖွင့်၍မရပါ။', 'If you forget the password, the backup cannot be decrypted.'],
  ['Password ကို app က မသိမ်းပါ။', 'The app does not store your password.'],
  ['အဟောင်း unencrypted JSON backup များကိုလည်း restore လုပ်နိုင်သည်။', 'Older unencrypted JSON backups can also be restored.'],
  ['အနည်းဆုံး ၈ လုံး', 'at least 8 characters'],
  ['Password ဖြင့် encrypt လုပ်ပြီး Backup သိမ်းမည် (.json)', 'Encrypt with password and save backup (.json)'],
  ['Restore password (encrypted backup အတွက်)', 'Restore password (for encrypted backups)'],
  ['Backup password', 'Backup password'],
  ['Password ထပ်ထည့်ပါ', 'Confirm password'],
  ['Backup ပြန်ထည့်မည်', 'Restore backup'],
  ['နောက်ဆုံး သိမ်းပြီး', 'Last saved'],
  ['နောက်ဆုံး Download တောင်းဆို', 'Last download requested'],
  ['နောက်ဆုံး Backup', 'Last backup'],
  ['Backup မလုပ်ရသေးပါ', 'No backup yet'],
  ['Iris — အသုံးစာရင်း', 'Iris — Finance'],
  ['အသုံးစာရင်း', 'Finance'],
  ['စုစုပေါင်း လက်ကျန်ငွေ (MMK)', 'Total balance (MMK)'],
  ['စာရင်းအသစ်', 'New entry'],
  ['စာရင်းပြင်ရန်', 'Edit entry'],
  ['ပြင်ဆင်ချက် သိမ်းမည်', 'Save changes'],
  ['စာရင်းသွင်း', 'Add entry'],
  ['စာရင်းသွင်းပြီးပါပြီ', 'Entry added'],
  ['စာရင်းမရှိပါ', 'No entries'],
  ['မှတ်တမ်း', 'Records'],
  ['အမျိုးအစား အားလုံး', 'All types'],
  ['Category အားလုံး', 'All categories'],
  ['ကာလအားလုံး', 'All periods'],
  ['လအားလုံး', 'All months'],
  ['ကာလအမျိုးအစား', 'Period type'],
  ['ရက်စွဲရွေးရန်', 'Choose date'],
  ['လစဉ်', 'Monthly'],
  ['အပတ်စဉ်', 'Weekly'],
  ['နေ့စဉ်', 'Daily'],
  ['ဒီနေ့', 'Today'],
  ['ရှာရန်…', 'Search…'],
  ['ရှာရန်', 'Search'],
  ['Reset', 'Reset'],
  ['အားလုံး', 'All'],
  ['အမျိုးအစား', 'Type'],
  ['ထွက်ငွေ', 'Expense'],
  ['ဝင်ငွေ', 'Income'],
  ['ငွေလွှဲ', 'Transfer'],
  ['ငွေပမာဏ', 'Amount'],
  ['ငွေပမာဏ (MMK)', 'Amount (MMK)'],
  ['ငွေကြေး', 'Currency'],
  ['ဘယ်နှကျပ်', 'MMK per unit'],
  ['အကောင့်', 'Account'],
  ['အကောင့် အားလုံး', 'All accounts'],
  ['အကောင့်အမည်', 'Account name'],
  ['အကောင့်အသစ် ထည့်မည်', 'Add new account'],
  ['လက်ခံမည့် အကောင့်', 'Destination account'],
  ['လွှဲမည့် အကောင့် (မှ)', 'From account'],
  ['ငွေလွှဲသည် အကောင့်လက်ကျန်ကို ပြောင်းလဲသော်လည်း ဝင်ငွေ/ထွက်ငွေနှင့် Savings % တွင် မပါဝင်ပါ။', 'Transfers change account balances but are not included in income/expenses or Savings %.'],
  ['အကြောင်းအရာ (မဖြည့်လည်းရ)', 'Description (optional)'],
  ['ရက်စွဲ', 'Date'],
  ['မှတ်ချက်', 'Note'],
  ['လရွေးရန်', 'Choose month'],
  ['အစီရင်ခံ ကာလ', 'Report period'],
  ['အစီရင်ခံ', 'Report'],
  ['အသေးစိတ် မှတ်တမ်း', 'Detailed records'],
  ['ကာလအစ', 'Opening period'],
  ['ကာလအဆုံး', 'Closing period'],
  ['ပြောင်းလဲမှု', 'Change'],
  ['စုမိသည့် ရာခိုင်နှုန်း', 'Savings rate'],
  ['Savings % = (ဝင်ငွေ − ထွက်ငွေ) ÷ ဝင်ငွေ × 100', 'Savings % = (Income − Expenses) ÷ Income × 100'],
  ['ဝင်ငွေမရှိသော ကာလတွင် Savings % မတွက်နိုင်ပါ။', 'Savings % cannot be calculated for a period with no income.'],
  ['ကာလအားလုံး', 'All periods'],
  ['ခုနှစ်၊', 'year,'],
  ['ခု', 'items'],
  ['Budget သိမ်းမည်', 'Save budget'],
  ['Budget သတ်မှတ်ထားခြင်း မရှိသေးပါ', 'No budget set yet'],
  ['ကန့်သတ်ပမာဏ (MMK)', 'Limit (MMK)'],
  ['အကြွေး', 'Debt'],
  ['ပေးရန်ကျန် (အကြွေးတင်)', 'Payable (debt owed)'],
  ['ရရန်ကျန် (ချေးထားငွေ)', 'Receivable (money lent)'],
  ['ပေးရန် (Payable)', 'Payable'],
  ['ရရန် (Receivable)', 'Receivable'],
  ['ပြန်ဆပ်ရမည့်ရက်', 'Due date'],
  ['အကြွေးဆပ်', 'Debt payment'],
  ['အကြွေးပြန်ရ', 'Debt repayment received'],
  ['အကြွေးစာရင်း မရှိသေးပါ', 'No debt records yet'],
  ['အကြွေးဆပ်မည်', 'Pay debt'],
  ['လက်ခံမည်', 'Receive payment'],
  ['ကျန်ငွေ:', 'Remaining:'],
  ['ကျန်:', 'Remaining:'],
  ['ကျသင့်ရက်:', 'Due date:'],
  ['မူလ:', 'Original:'],
  ['ဆပ်ပြီး:', 'Paid:'],
  ['ဆပ်ခဲ့သည့် မှတ်တမ်းများ', 'Payment history'],
  ['ဆပ်ခဲ့သည့် မှတ်တမ်း မရှိသေးပါ', 'No payment history yet'],
  ['ယခင်ဆပ်ပြီးငွေ:', 'Previously paid:'],
  ['မူလဖိုင်တွင် တစ်ကြိမ်စီ၏ ရက်စွဲမပါပါ', 'The original file does not include dates for individual payments'],
  ['ချိတ်ထားသော ဝင်/ထွက်ငွေစာရင်းကို ဖျက်ထားသည်။ Payment History ကို မဖျက်ပါ။', 'The linked income/expense entry was deleted. Payment history is retained.'],
  ['ဆပ်မည်', 'Pay'],
  ['ဆပ်သည့်ရက်', 'Payment date'],
  ['ဆပ်ပြီး', 'Paid'],
  ['ပေးဆပ်မှတ်တမ်း သိမ်းမည်', 'Save payment record'],
  ['မဆပ်တော့ပါ', 'Cancel payment'],
  ['ဝင်/ထွက်ငွေ စာရင်းထဲပါ ထည့်မည်', 'Also add to income/expense records'],
  ['ထပ်တလဲလဲ', 'Recurring'],
  ['ထပ်တလဲလဲ အသုံးစရိတ်', 'Recurring expenses'],
  ['ထပ်တလဲလဲ စာရင်း', 'Recurring entry'],
  ['ထပ်တလဲလဲစာရင်း', 'Recurring entry'],
  ['ခေါင်းစဉ်', 'Title'],
  ['အကြိမ်အရေအတွက်', 'Frequency'],
  ['နောက်တစ်ကြိမ် ကျသင့်မည့်ရက်', 'Next due date'],
  ['နောက်တစ်ကြိမ်:', 'Next:'],
  ['ယခုထည့်', 'Add now'],
  ['စီမံချက်', 'Plan'],
  ['ဆက်တင်', 'Settings'],
  ['ဘာသာစကား / Language', 'Language'],
  ['မြန်မာ', 'Myanmar'],
  ['Cash / Bank / Wallet အကောင့်များ', 'Cash / Bank / Wallet accounts'],
  ['အမျိုးအစား', 'Type'],
  ['Cash (ငွေသား)', 'Cash'],
  ['Bank (ဘဏ်)', 'Bank'],
  ['Wallet (Mobile Wallet)', 'Wallet (Mobile Wallet)'],
  ['Wallet (KBZPay/Wave)', 'Wallet (KBZPay/Wave)'],
  ['ငွေသား', 'Cash'],
  ['ဘဏ်', 'Bank'],
  ['ကနဦး လက်ကျန်ငွေ (MMK)', 'Opening balance (MMK)'],
  ['Backup & Restore', 'Backup & Restore'],
  ['PIN / Biometric Security', 'PIN / Biometric Security'],
  ['PIN အသစ် (၄–၈ လုံး)', 'New PIN (4–8 digits)'],
  ['PIN သတ်မှတ်မည်', 'Set PIN'],
  ['PIN သတ်မှတ်ပြီးပါပြီ', 'PIN set'],
  ['PIN ပိတ်မည်', 'Disable PIN'],
  ['PIN ပိတ်ပြီးပါပြီ', 'PIN disabled'],
  ['PIN Lock ပိတ်မလား။', 'Disable PIN lock?'],
  ['လက်ဗွေ / မျက်နှာဖြင့် ဖွင့်မည်', 'Unlock with fingerprint / face'],
  ['လက်ဗွေ / မျက်နှာ (Biometric) ထည့်မည်', 'Set up fingerprint / face (Biometric)'],
  ['Biometric ထည့်ပြီးပါပြီ', 'Biometric set up'],
  ['PIN ကို အရင်သတ်မှတ်ပါ', 'Set a PIN first'],
  ['Auto-Lock အချိန်', 'Auto-lock duration'],
  ['ချက်ချင်း (App မှ ထွက်လျှင်)', 'Immediately (when leaving the app)'],
  ['စက္ကန့်', 'seconds'],
  ['မိနစ်', 'minutes'],
  ['Auto-Lock အချိန် သိမ်းပြီးပါပြီ', 'Auto-lock duration saved'],
  ['PIN ရှိမှ အလုပ်လုပ်သည်။', 'Requires a PIN to work.'],
  ['App ကို မသုံးဘဲထားသည့်အချိန် သို့မဟုတ် နောက်ခံသို့ပို့ထားသည့်အချိန် သတ်မှတ်ချက်ပြည့်လျှင် lock ဖြစ်မည်။', 'The app locks after the selected duration while idle or in the background.'],
  ['PIN သည် app မျက်နှာပြင်ကိုသာ ကာကွယ်ပြီး ဖိုင် encrypt မလုပ်ပါ။', 'The PIN protects only the app screen and does not encrypt files.'],
  ['PIN မေ့လျှင် ပြန်ယူ၍မရပါ။', 'A forgotten PIN cannot be recovered.'],
  ['ဖုန်းထဲ ထည့်မည်', 'Install on device'],
  ['App ကိုဖွင့်ရန် PIN ထည့်ပါ', 'Enter your PIN to open the app'],
  ['ဖွင့်မည်', 'Unlock'],
  ['PIN မှားနေပါသည်', 'Incorrect PIN'],
  ['မအောင်မြင်ပါ။ PIN ဖြင့်ဖွင့်ပါ။', 'Failed. Unlock with your PIN.'],
  ['မအောင်မြင်ပါ', 'Failed'],
  ['ဤဖုန်း/Browser တွင် မရနိုင်ပါ', 'Not available on this device/browser'],
  ['PIN ကို ဂဏန်း ၄–၈ လုံး၊ နှစ်ကြိမ်တူအောင် ထည့်ပါ', 'Enter a 4–8 digit PIN identically in both fields'],
  ['ထပ်ထည့်ပါ', 'Confirm'],
  ['ထပ်မထည့်ပါနှင့်', 'Do not add again'],
  ['မပြင်တော့ပါ', 'Cancel editing'],
  ['သိမ်းမည်', 'Save'],
  ['သိမ်းပြီးပါပြီ', 'Saved'],
  ['ပြင်ပြီးပါပြီ', 'Updated'],
  ['ပြင်', 'Edit'],
  ['ဖျက်', 'Delete'],
  ['ဖျက်မလား။', 'Delete?'],
  ['ကြည့်မည်', 'View'],
  ['ဖယ်ရှားမည်', 'Remove'],
  ['ပိတ်မည်', 'Close'],
  ['ပေးရန်', 'Payable'],
  ['ရရန်', 'Receivable'],
  ['ရှင်းပြီး ✓', 'Settled ✓'],
  ['အစားအသောက်', 'Food'],
  ['သွားလာရေး', 'Transport'],
  ['အိမ်အသုံးစရိတ်', 'Household'],
  ['ဖုန်း/အင်တာနက်', 'Phone/Internet'],
  ['ကျန်းမာရေး', 'Health'],
  ['ပညာရေး', 'Education'],
  ['စီးပွားရေး', 'Business'],
  ['အထွေထွေ', 'General'],
  ['အခြား', 'Other'],
  ['လစာ', 'Salary'],
  ['ရောင်းရငွေ', 'Sales'],
  ['ဤစာရင်းကို ဖျက်မလား။', 'Delete this entry?'],
  ['စာရင်းကို ဖျက်မလား။', 'Delete this entry?'],
  ['ဖိုင်သိမ်းရာတွင် အဆင်မပြေပါ', 'Unable to save the file'],
  ['နောက်ဆုံး သိမ်းပြီး:', 'Last saved:'],
  ['နောက်ဆုံး Download တောင်းဆို:', 'Last download requested:'],
  ['နောက်ဆုံး Backup:', 'Last backup:'],
  ['အသုံးစရိတ် မရှိသေးပါ', 'No expenses yet'],
  ['သိမ်းထားသော ပြေစာဓာတ်ပုံ', 'Saved receipt photo'],
  ['မှတ်ချက်:', 'Note:'],
  ['ဥပမာ - ', 'e.g. '],
  ['မဖြည့်လည်းရ', 'optional'],
  ['ထုတ်ယူသည့်ရက်:', 'Export date:'],
  ['စုစုပေါင်း ', 'Total '],
  ['ငွေလွှဲ', 'Transfer'],
  ['နေ့စဉ်', 'Daily'],
  ['အပတ်စဉ်', 'Weekly'],
  ['လစဉ်', 'Monthly'],
  ['စာရင်း ', 'Entries '],
  [' ခု', ' items'],
  ['အလိုအလျောက် ထည့်သွင်းပြီးပါပြီ', 'added automatically'],
  ['ထပ်ထည့်မလား။', 'Add it?'],
  ['လက်ကျန်ငွေ', 'Balance'],
  ['နှိပ်၍ ချက်ချင်းစာရင်းသွင်းနိုင်သည်။', 'click to add it immediately.'],
  ['သို့) ', 'or '],
  ['ရန်', 'to'],
  ['ကျပ်', 'MMK'],
  ['လဲနှုန်း', 'Exchange rate'],
  ['ကျပ်ငွေတန်ဖိုး (MMK)', 'MMK equivalent'],
  ['မူရင်းပမာဏ', 'Original amount'],
  ['အကြောင်းအရာ', 'Description'],
  ['နောက်ဆုံး သိမ်းပြီး', 'Last saved'],
  ['နောက်ဆုံး Backup', 'Last backup'],
  ['Backup ပြန်ထည့်မည်', 'Restore backup'],
  ['ကာလအစ', 'Period start'],
  ['အကောင့်အသစ်', 'New account'],
  ['အစားအသောက်', 'Food'],
  ['မူရင်းဓာတ်ပုံ မပြောင်းပါ။', 'The original photo will not be changed.'],
  ['KBZPay', 'KBZPay'],
  ['လက်ခံမည်', 'Receive'],
  ['ကာလ', 'Period'],
  ['အကောင့်အမည်', 'Account name'],
  ['စာရင်းမရှိသေးပါ', 'No entries yet'],
  ['စာရင်းသွင်းပြီးပါပြီ', 'Entry added'],
  ['အကြွေးဆပ်မည်', 'Pay debt'],
  ['အကြွေးစာရင်း', 'Debt record'],
  ['ဖုန်းထဲ ထည့်မည်', 'Install on device'],
  ['Excel (.xlsx) ထုတ်မည်', 'Export Excel (.xlsx)'],
  ['PDF Report ထုတ်မည်', 'Export PDF report'],
  ['အကောင့်အားလုံး', 'All accounts'],
  ['စက္ကန့် ၃၀', '30 seconds'],
  ['၁ မိနစ်', '1 minute'],
  ['အနည်းဆုံး ၈ လုံး', 'at least 8 characters'],
  ['စာရင်းအသစ်', 'New entry'],
  ['အကြောင်းအရာ (မဖြည့်လည်းရ)', 'Description (optional)'],
  ['လက်ဗွေ / မျက်နှာ', 'Fingerprint / face'],
  ['ထုတ်ယူနိုင်ပါသည်။', 'can be exported.'],
  ['ရက်စေ့လျှင်', 'On the due date,'],
  ['Android APK: Downloads / Shwe Wallet ထဲသို့ သိမ်းမည် (Android 10+)။', 'Android APK: Saves to Downloads / Shwe Wallet (Android 10+).'],
  ['ဥပမာ - ထမင်းဆိုင်', 'e.g. Restaurant'],
  ['ဥပမာ - ကိုအောင်', 'e.g. Alex'],
  ['ဥပမာ - အိမ်လခ / WiFi', 'e.g. Rent / WiFi'],
  ['30 sec — စက္ကန့် ၃၀', '30 seconds'],
  ['1 min — ၁ မိနစ်', '1 minute'],
  ['5 min — ၅ မိနစ်', '5 minutes'],
  ['ကနဦး:', 'Opening:'],
  ['မှ', 'from'],
  ['အထိ', 'to'],
  ['အကောင့်', 'Account'],
  ['နှင့်', 'and'],
  ['ပါ', 'also'],
  ['မရှိသေးပါ', 'not yet available']
];

const escapeRegExp = text => text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const SOURCE_PHRASES = {
  en: MY_TO_EN.filter(([from]) => Array.from(from).length >= 2 && !['မှ', 'ပါ', 'ရန်', 'ခု'].includes(from)).map(([from, to]) => [from, to]).sort((a, b) => b[0].length - a[0].length)
};
const REPLACERS = {};
for (const lang of ['en']) {
  const pairs = SOURCE_PHRASES[lang];
  const seen = new Set();
  const unique = pairs.filter(([from]) => !seen.has(from) && seen.add(from));
  if (unique.length) REPLACERS[lang] = {
    regex: new RegExp(unique.map(([from]) => escapeRegExp(from)).join('|'), 'g'),
    replacements: new Map(unique)
  };
}

function normalizeLanguage(lang) {
  const value = String(lang ?? '').trim().toLowerCase();
  return LANGUAGES.has(value) ? value : null;
}

function getLanguage() {
  try {
    const stored = normalizeLanguage(globalThis.localStorage?.getItem(LANGUAGE_KEY));
    if (stored) return stored;
  } catch { /* localStorage can be unavailable in restricted contexts */ }
  const documentLang = normalizeLanguage(globalThis.document?.documentElement?.lang);
  return documentLang || 'my';
}

function translateText(value, lang = getLanguage()) {
  if (typeof value !== 'string' || !value) return value;
  const target = normalizeLanguage(lang) || getLanguage();
  if (target === 'my') return value; // Burmese source copy is restored from each node's saved original.
  const replacer = REPLACERS.en;
  if (!replacer) return value;
  // One longest-first alternation performs non-cascading phrase replacement, leaving
  // dates, amounts, IDs, and unrelated/user-entered text untouched.
  return value.replace(replacer.regex, phrase => replacer.replacements.get(phrase) ?? phrase);
}

function isEditableTextControl(element) {
  return element?.nodeType === 1 && (
    element.matches('textarea, [contenteditable="true"], [role="textbox"]') ||
    (element.matches('input') && !['button', 'submit', 'reset', 'checkbox', 'radio', 'file', 'image', 'range', 'color'].includes((element.type || '').toLowerCase()))
  );
}

function allowedTextNode(node) {
  const parent = node.parentElement;
  if (!parent || isEditableTextControl(parent)) return false;
  if (parent.closest('script, style, noscript, textarea, [contenteditable="true"], [role="textbox"], .user-content, [data-no-i18n]')) return false;
  return true;
}

function translateNode(node, lang) {
  if (!node) return;
  const current = node.nodeValue || '';
  const previousRendered = renderedText.get(node);
  if (!originalText.has(node) || current !== previousRendered) originalText.set(node, current);
  const source = originalText.get(node);
  const value = lang === 'en' ? translateText(source, 'en') : source;
  if (current !== value) node.nodeValue = value;
  renderedText.set(node, value);
}
function translateAttribute(element, attribute, lang) {
  const current = element.getAttribute(attribute) || '';
  let saved = originalAttributes.get(element);
  if (!saved) { saved = new Map(); originalAttributes.set(element, saved); }
  let entry = saved.get(attribute);
  if (!entry || current !== entry.rendered) { entry = { source: current, rendered: current }; saved.set(attribute, entry); }
  const value = lang === 'en' ? translateText(entry.source, 'en') : entry.source;
  if (current !== value) element.setAttribute(attribute, value);
  entry.rendered = value;
}

function updateDocumentMetadata(lang) {
  const doc = globalThis.document;
  if (!doc) return;
  if (doc.documentElement) doc.documentElement.lang = lang;
  const title = doc.querySelector('title');
  if (title) translateNode(title.firstChild, lang);
  const description = doc.querySelector('meta[name="description"]');
  if (description) translateAttribute(description, 'content', lang);
  const languageSelect = doc.getElementById('languageSelect');
  if (languageSelect && languageSelect.value !== lang) languageSelect.value = lang;
}

let observer = null;
let isApplying = false;
const originalText = new WeakMap();
const renderedText = new WeakMap();
const originalAttributes = new WeakMap();
function startObserver() {
  const doc = globalThis.document;
  if (!doc?.body || typeof globalThis.MutationObserver !== 'function') return;
  if (!observer) observer = new MutationObserver(() => {
    if (!isApplying) applyTranslations(doc.body, getLanguage());
  });
  observer.observe(doc.body, { subtree: true, childList: true, characterData: true, attributes: true, attributeFilter: ['placeholder', 'aria-label', 'alt', 'title'] });
}

function applyTranslations(root = globalThis.document?.body, lang = getLanguage()) {
  const targetLang = normalizeLanguage(lang) || getLanguage();
  const doc = globalThis.document;
  if (!root || !doc) return root;
  const scope = root.nodeType === 9 ? root.documentElement : root;
  if (!scope) return root;
  isApplying = true;
  if (observer) observer.disconnect();
  try {
    updateDocumentMetadata(targetLang);
    const walker = doc.createTreeWalker(scope, globalThis.NodeFilter?.SHOW_TEXT ?? 4);
    const textNodes = [];
    while (walker.nextNode()) textNodes.push(walker.currentNode);
    for (const node of textNodes) {
      if (!allowedTextNode(node)) continue;
      translateNode(node, targetLang);
    }

    const elements = [];
    if (scope.nodeType === 1) elements.push(scope);
    if (scope.querySelectorAll) elements.push(...scope.querySelectorAll('*'));
    for (const element of elements) {
      for (const attribute of ['placeholder', 'aria-label', 'alt', 'title']) {
        if (!element.hasAttribute(attribute)) continue;
        translateAttribute(element, attribute, targetLang);
      }
    }
  } finally {
    isApplying = false;
    startObserver();
  }
  return root;
}

function findRemainingBurmeseUI(root = globalThis.document?.body) {
  const doc = globalThis.document;
  if (!root || !doc) return [];
  const scope = root.nodeType === 9 ? root.documentElement : root;
  if (!scope) return [];
  const found = [];
  const burmese = /[\u1000-\u109f\ua9e0-\ua9ff\uaa60-\uaa7f]/;
  const walker = doc.createTreeWalker(scope, globalThis.NodeFilter?.SHOW_TEXT ?? 4);
  while (walker.nextNode()) {
    const node = walker.currentNode;
    if (allowedTextNode(node) && burmese.test(node.nodeValue || '')) found.push(node.nodeValue.trim());
  }
  const elements = [];
  if (scope.nodeType === 1) elements.push(scope);
  if (scope.querySelectorAll) elements.push(...scope.querySelectorAll('*'));
  for (const element of elements) {
    for (const attribute of ['placeholder', 'aria-label', 'alt', 'title']) {
      const value = element.getAttribute?.(attribute);
      if (value && burmese.test(value)) found.push(`${attribute}: ${value}`);
    }
  }
  const title = doc.querySelector('title')?.textContent || '';
  const description = doc.querySelector('meta[name="description"]')?.getAttribute('content') || '';
  if (burmese.test(title)) found.push(`title: ${title}`);
  if (burmese.test(description)) found.push(`description: ${description}`);
  return found.filter(Boolean);
}

// Keep the helper self-contained: changing the language select persists the choice,
// updates the current DOM, and emits a standard event for app code to react to.
if (globalThis.document) {
  globalThis.document.addEventListener('change', event => {
    if (event.target?.id === 'languageSelect') setLanguage(event.target.value);
  });
  if (globalThis.document.readyState === 'loading') {
    globalThis.document.addEventListener('DOMContentLoaded', () => {
      applyTranslations(globalThis.document.body, getLanguage());
      startObserver();
    }, { once: true });
  } else {
    applyTranslations(globalThis.document.body, getLanguage());
    startObserver();
  }
}

function setLanguage(lang) {
  const normalized = normalizeLanguage(lang);
  if (!normalized) throw new RangeError('Language must be "my" or "en".');
  try { globalThis.localStorage?.setItem(LANGUAGE_KEY, normalized); } catch { /* continue in-memory */ }
  if (globalThis.document) {
    applyTranslations(globalThis.document.body, normalized);
    const EventClass = globalThis.CustomEvent;
    if (typeof EventClass === 'function') {
      globalThis.document.dispatchEvent(new EventClass('languagechange', { detail: { language: normalized } }));
    }
  }
  return normalized;
}

/* ===== app.js ===== */
const $ = id => document.getElementById(id);
const originalAlert = window.alert.bind(window), originalConfirm = window.confirm.bind(window);
window.alert = message => originalAlert(translateText(message));
window.confirm = message => originalConfirm(translateText(message));

const KEY = 'financePro2Transactions', ACCKEY = 'financePro2Accounts', BUDKEY = 'financePro2Budgets',
  DEBTKEY = 'financePro2Debts', GOALKEY = 'financePro2Goals',
  AUDITKEY = 'financePro2AuditLog', PINKEY = 'financePro2PinHash', BIOKEY = 'financePro2BioId',
  RATEKEY = 'financePro2Rates', BACKUPKEY = 'financePro2LastBackup', LOCKKEY = 'financePro2AutoLock',
  LANGKEY = 'financePro2Language';

const ALL_KEYS = [KEY, ACCKEY, BUDKEY, DEBTKEY, GOALKEY, AUDITKEY, PINKEY, BIOKEY, RATEKEY, BACKUPKEY, LOCKKEY, LANGKEY];

const CATS = {
  income: ['လစာ', 'ရောင်းရငွေ', 'စီးပွားရေး', 'အကြွေးပြန်ရ', 'အထွေထွေ', 'အခြား'],
  expense: ['အစားအသောက်', 'သွားလာရေး', 'အိမ်အသုံးစရိတ်', 'ဖုန်း/အင်တာနက်', 'ကျန်းမာရေး', 'ပညာရေး', 'စီးပွားရေး', 'အကြွေးဆပ်', 'အထွေထွေ', 'အခြား']
};

const DEFAULT_WALLET = [
  { id: 'acc-cash', name: 'Cash', type: 'Cash', initBalance: 0 },
  { id: 'acc-kpay', name: 'KPay', type: 'Wallet', initBalance: 0 },
  { id: 'acc-wave', name: 'Wave', type: 'Wallet', initBalance: 0 },
  { id: 'acc-bank-card', name: 'Bank Card', type: 'Bank Card', initBalance: 0 },
  { id: 'acc-bank-acc', name: 'Bank Acc', type: 'Bank Account', initBalance: 0 }
];

function normalizeAccount(a, fallbackId) {
  if (!a || typeof a !== 'object') return null;
  const id = String(a.id || fallbackId || '').trim();
  const name = String(a.name || '').trim().slice(0, 60);
  if (!id || !name) return null;
  const validTypes = ['Cash', 'Wallet', 'Bank Card', 'Bank Account'];
  const type = validTypes.includes(a.type) ? a.type : 'Wallet';
  const initBalance = Number.isFinite(Number(a.initBalance)) ? Number(a.initBalance) : 0;
  return { id, name, type, initBalance };
}

function accountNameById(id) {
  const found = accounts.find(a => a.id === id);
  return found ? found.name : (accounts[0]?.name || 'Cash');
}

function inferAccountType(name) {
  const low = String(name || '').toLowerCase();
  if (low.includes('cash') || low.includes('ငွေသား')) return 'Cash';
  if (low.includes('card') || low.includes('ကတ်')) return 'Bank Card';
  if (low.includes('bank') || low.includes('ဘဏ်') || low.includes('kbz') || low.includes('aya') || low.includes('cb') || low.includes('yoma') || low.includes('mab') || low.includes('uab')) return 'Bank Account';
  return 'Wallet';
}

function resolveOrCreateAccountByName(rawName) {
  const clean = String(rawName || '').trim().slice(0, 60);
  if (!clean) return accounts[0]?.id || 'acc-cash';
  const existing = accounts.find(a => a.name.toLowerCase() === clean.toLowerCase());
  if (existing) return existing.id;
  const created = normalizeAccount({ id: uid('acc'), name: clean, type: inferAccountType(clean), initBalance: 0 });
  if (!created) return accounts[0]?.id || 'acc-cash';
  const next = [...accounts, created];
  if (saveData(ACCKEY, next)) {
    accounts = next;
    recordAudit('CREATE', 'account', `အကောင့်အသစ် ထည့်သည်: ${created.name} (${created.type})`);
  }
  return created.id;
}

const saveAccounts = () => saveData(ACCKEY, accounts);

function loadData(key, fallback) {
  try {
    const val = getItemSync(key, fallback);
    return val === null || val === undefined ? fallback : val;
  } catch { return fallback; }
}
function saveData(key, val) {
  try { setItemSync(key, val); return true; }
  catch { alert('ဖုန်းတွင် သိမ်း၍မရပါ။ Storage ပြည့်နေခြင်း ရှိမရှိ စစ်ပါ။'); return false; }
}

function normalizeTx(t, fallbackId) {
  if (!t || typeof t !== 'object') return null;
  const id = t.id ?? fallbackId, updatedAt = Number(t.updatedAt) || 0;
  if (id === undefined || id === null) return null;
  const amount = Number(t.amount), rate = t.rate === undefined || t.rate === null ? 1 : Number(t.rate);
  const type = ['income', 'expense'].includes(t.type) ? t.type : 'expense';
  if (t.deleted) {
    if (validDate(t.date) && amount > 0 && rate > 0) {
      return {
        id, deleted: true, deletedAt: Number(t.deletedAt) || updatedAt || Date.now(),
        type, accountId: String(t.accountId || DEFAULT_ACCOUNT_ID),
        category: String(t.category || 'အထွေထွေ'),
        description: String(t.description || ''),
        amount, currency: String(t.currency || 'MMK'), rate, date: t.date, updatedAt,
        createdAt: Number(t.createdAt) || updatedAt, receipt: normalizeReceipt(t.receipt),
        debtPaymentId: t.debtPaymentId ? String(t.debtPaymentId) : ''
      };
    }
    return { id, deleted: true, deletedAt: Number(t.deletedAt) || updatedAt || Date.now(), updatedAt };
  }
  if (!validDate(t.date) || !(amount > 0) || !(rate > 0) || !Number.isFinite(amount * rate)) return null;
  if (t.type === 'transfer') return null;
  return {
    id, type,
    accountId: String(t.accountId || DEFAULT_ACCOUNT_ID),
    category: String(t.category || 'အထွေထွေ'),
    description: String(t.description || ''),
    amount, currency: String(t.currency || 'MMK'), rate, date: t.date, updatedAt,
    createdAt: Number(t.createdAt) || updatedAt, receipt: normalizeReceipt(t.receipt),
    debtPaymentId: t.debtPaymentId ? String(t.debtPaymentId) : ''
  };
}

let records = [];
let accounts = [...DEFAULT_WALLET];
let budgets = {};
let debts = [];
let goals = [];
let auditLog = [];
let editId = null, pendingReceipt = null, receiptLoading = false, receiptRequest = 0;
let undoStack = [];
let undoBannerTimer = null;

const live = () => records.filter(t => !t.deleted);
const deletedRecords = () => records.filter(t => t.deleted && validDate(t.date) && Number(t.amount) > 0);
const saveTx = () => saveData(KEY, records);
const saveBud = () => saveData(BUDKEY, budgets);
const saveDebt = () => saveData(DEBTKEY, debts);
const saveGoals = () => saveData(GOALKEY, goals);

function recordAudit(action, entityType, summary, details = '') {
  const entry = createAuditEntry(action, entityType, summary, details, Date.now());
  auditLog = [entry, ...auditLog].slice(0, MAX_AUDIT_ENTRIES);
  saveData(AUDITKEY, auditLog);
}

function showUndoBanner(label, restoreFn) {
  undoStack.push({ label, restoreFn });
  $('undoLastBtn').disabled = false;
  $('undoBannerText').textContent = label;
  $('undoBanner').classList.remove('hidden');
  clearTimeout(undoBannerTimer);
  undoBannerTimer = setTimeout(() => {
    $('undoBanner').classList.add('hidden');
  }, 8000);
}

function triggerUndo() {
  const item = undoStack.pop();
  $('undoLastBtn').disabled = undoStack.length === 0;
  $('undoBanner').classList.add('hidden');
  clearTimeout(undoBannerTimer);
  if (!item) return;
  item.restoreFn();
}

$('undoBannerBtn').onclick = triggerUndo;
$('undoLastBtn').onclick = triggerUndo;

function mergeTx(a, b) {
  const map = new Map(a.map(t => [String(t.id), t]));
  for (const t of b) {
    const old = map.get(String(t.id));
    if (!old || t.updatedAt > old.updatedAt) map.set(String(t.id), t);
  }
  return [...map.values()];
}

const pad = n => String(n).padStart(2, '0');
const today = () => { const d = new Date(); return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`; };
const num = n => new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 }).format(n || 0);
const money = n => num(n) + (getLanguage() === 'en' ? ' MMK' : ' ကျပ်');
const mmk = t => t.amount * t.rate;
const monthLabel = v => { const [y, m] = v.split('-'); return getLanguage() === 'en' ? `${new Date(Number(y), Number(m) - 1, 1).toLocaleString('en-US', { month: 'long' })} ${y}` : `${y} ခုနှစ်၊ ${Number(m)} လ`; };
const el = (tag, cls, text) => { const e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; };

let toastTimer;
function toast(msg) { $('toast').textContent = msg; applyTranslations($('toast'), getLanguage()); $('toast').classList.add('show'); clearTimeout(toastTimer); toastTimer = setTimeout(() => $('toast').classList.remove('show'), 2600); }
function setOptions(select, items, value, fallback) {
  if (!select) return;
  select.replaceChildren(...items.map(([v, label]) => { const o = el('option', '', label); o.value = v; return o; }));
  select.value = items.some(i => i[0] === value) ? value : fallback;
}

function getWeekRange(dateStr) {
  const d = new Date(dateStr + 'T00:00:00');
  const day = d.getDay();
  const diffToMon = (day === 0 ? -6 : 1 - day);
  const mon = new Date(d); mon.setDate(d.getDate() + diffToMon);
  const sun = new Date(mon); sun.setDate(mon.getDate() + 6);
  const fmt = x => `${x.getFullYear()}-${pad(x.getMonth() + 1)}-${pad(x.getDate())}`;
  return [fmt(mon), fmt(sun)];
}

function matchPeriod(txDate, pType, pDate, pMonth) {
  if (pType === 'all') return true;
  if (pType === 'day') return txDate === pDate;
  if (pType === 'week') {
    const [s, e] = getWeekRange(pDate);
    return txDate >= s && txDate <= e;
  }
  if (pType === 'month') return pMonth === 'all' || txDate.startsWith(pMonth);
  return true;
}

function advanceDate(dateStr, freq) {
  const d = new Date(dateStr + 'T00:00:00');
  if (freq === 'daily') d.setDate(d.getDate() + 1);
  else if (freq === 'weekly') d.setDate(d.getDate() + 7);
  else {
    const day = d.getDate(); d.setDate(1); d.setMonth(d.getMonth() + 1);
    const last = new Date(d.getFullYear(), d.getMonth() + 1, 0).getDate(); d.setDate(Math.min(day, last));
  }
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

function showPage(name) {
  document.querySelectorAll('.page').forEach(p => p.classList.toggle('hidden', p.id !== 'page-' + name));
  document.querySelectorAll('.tabs button').forEach(b => b.classList.toggle('on', b.dataset.page === name));
  scrollTo(0, 0);
}
document.querySelectorAll('.tabs button').forEach(b => b.onclick = () => showPage(b.dataset.page));

function showSubPage(sub) {
  document.querySelectorAll('.subtabs button').forEach(x => x.classList.toggle('on', x.dataset.sub === sub));
  document.querySelectorAll('.subpage').forEach(p => p.classList.toggle('hidden', p.id !== 'sub-' + sub));
}
document.querySelectorAll('.subtabs button').forEach(b => b.onclick = () => showSubPage(b.dataset.sub));

const formType = () => document.querySelector('input[name=type]:checked').value;
const setType = v => { const elRadio = document.querySelector(`input[name=type][value=${v}]`); if (elRadio) elRadio.checked = true; };

function syncAccountSuggestions() {
  if (!$('accountSuggestions')) return;
  $('accountSuggestions').replaceChildren(...accounts.map(a => {
    const opt = document.createElement('option');
    opt.value = a.name;
    return opt;
  }));
}

function updateFormUI(catVal, accVal) {
  const t = formType();
  const list = [...(CATS[t] || CATS.income)];
  if (catVal && !list.includes(catVal)) list.push(catVal);
  setOptions($('category'), list.map(c => [c, c]), catVal, list[0]);
  syncAccountSuggestions();
  if ($('accountNameInput')) {
    if (accVal) {
      $('accountNameInput').value = accountNameById(accVal);
    } else if (!$('accountNameInput').value.trim()) {
      $('accountNameInput').value = '';
    }
  }
}

function savedRates() { return loadData(RATEKEY, {}); }
function rateUI(value) {
  const c = $('currency').value;
  $('rateField').classList.toggle('hidden', c === 'MMK');
  $('rateLabel').textContent = `1 ${c} = ဘယ်နှကျပ်`;
  $('rate').value = c === 'MMK' ? 1 : value ?? savedRates()[c] ?? '';
}

document.querySelectorAll('input[name=type]').forEach(r => r.onchange = () => updateFormUI());
$('currency').onchange = () => rateUI();

function resetForm() {
  const type = formType() || 'income';
  $('txForm').reset(); setType(type);
  receiptRequest++; receiptLoading = false; $('saveBtn').disabled = false; $('receiptStatus').textContent = '';
  updateFormUI(); rateUI();
  $('date').value = today(); editId = null; pendingReceipt = null; renderReceiptPreview();
  $('formTitle').textContent = 'စာရင်းအသစ်'; $('saveBtn').textContent = 'သိမ်းမည်';
  $('cancelEdit').classList.add('hidden');
}

function startEdit(id) {
  const t = live().find(x => x.id === id); if (!t) return;
  if (t.debtPaymentId) return alert('အကြွေးဆပ်မှုနှင့် ချိတ်ထားသောစာရင်းဖြစ်၍ ငွေပမာဏ မပြင်နိုင်ပါ။ Payment History ကို စစ်ပါ။');
  receiptRequest++; receiptLoading = false; $('saveBtn').disabled = false; $('receiptStatus').textContent = '';
  editId = id; pendingReceipt = t.receipt; renderReceiptPreview(); setType(t.type);
  updateFormUI(t.category, t.accountId);
  $('description').value = t.description; $('amount').value = t.amount;
  $('currency').value = t.currency; rateUI(t.rate); $('date').value = t.date;
  $('formTitle').textContent = 'စာရင်းပြင်ရန်'; $('saveBtn').textContent = 'ပြင်ဆင်ချက် သိမ်းမည်';
  $('cancelEdit').classList.remove('hidden'); showPage('home');
}

function removeTx(id) {
  const target = live().find(t => t.id === id);
  if (!target) return;
  if (!confirm('ဤစာရင်းကို ဖျက်မလား။')) return;
  const before = records;
  const now = Date.now();
  records = records.map(t => t.id === id ? { ...t, deleted: true, deletedAt: now, updatedAt: now } : t);
  if (!saveTx()) { records = before; return; }
  if (editId === id) resetForm();

  const labelStr = `${target.type === 'income' ? 'ဝင်ငွေ' : 'ထွက်ငွေ'} ${money(mmk(target))} (${target.category})`;
  recordAudit('DELETE', 'transaction', `ဖျက်လိုက်သည်: ${labelStr}`, `ရက်စွဲ: ${target.date}${target.description ? ' · ' + target.description : ''}`);
  showUndoBanner(`ဖျက်လိုက်သည်: ${labelStr}`, () => restoreDeletedTx(id, true));
  refresh();
}

function restoreDeletedTx(id, fromUndo = false) {
  const target = records.find(t => t.id === id && t.deleted);
  if (!target) return;
  const before = records;
  const restored = normalizeTx({ ...target, deleted: false, updatedAt: Date.now() }, id);
  if (!restored) return;
  records = records.map(t => t.id === id ? restored : t);
  if (!saveTx()) { records = before; return; }
  const labelStr = `${restored.type === 'income' ? 'ဝင်ငွေ' : 'ထွက်ငွေ'} ${money(mmk(restored))} (${restored.category})`;
  recordAudit(fromUndo ? 'UNDO' : 'RESTORE', 'transaction', `ပြန်ယူလိုက်သည်: ${labelStr}`, `ရက်စွဲ: ${restored.date}`);
  refresh();
  toast('ဖျက်ထားသော စာရင်းကို ပြန်ယူပြီးပါပြီ');
}

$('txForm').onsubmit = e => {
  e.preventDefault();
  if (receiptLoading) return toast('ဓာတ်ပုံချုံ့ပြီးသည်အထိ ခဏစောင့်ပါ');
  const type = formType();
  const prevItem = editId !== null ? live().find(t => t.id === editId) : null;

  const item = normalizeTx({
    id: editId ?? Date.now() + '-' + Math.random().toString(36).slice(2, 7),
    type, accountId: resolveOrCreateAccountByName($('accountNameInput')?.value),
    category: $('category').value,
    description: $('description').value.trim(),
    amount: $('amount').value, currency: $('currency').value, rate: $('rate').value,
    date: $('date').value, updatedAt: Date.now(),
    createdAt: editId === null ? Date.now() : prevItem?.createdAt,
    receipt: pendingReceipt, debtPaymentId: editId === null ? '' : prevItem?.debtPaymentId
  });
  if (!$('accountNameInput')?.value.trim()) return alert('အကောင့်အမည် ရေးထည့်ပါ');
  if (!item || !(Number($('rate').value) > 0)) return alert('ငွေပမာဏ၊ လဲနှုန်း၊ ရက်စွဲ မှန်ကန်စွာဖြည့်ပါ');

  if (editId === null && findDuplicate(live(), item) && !confirm('တူညီတဲ့ စာရင်းရှိနေပါတယ်၊ ထပ်ထည့်မလား။')) return;
  const before = records;
  records = editId === null ? [...records, item] : records.map(t => t.id === editId ? item : t);
  if (!saveTx()) { records = before; return; }
  if (item.currency !== 'MMK') saveData(RATEKEY, { ...savedRates(), [item.currency]: item.rate });

  const edited = editId !== null;
  const typeLbl = item.type === 'income' ? 'ဝင်ငွေ' : 'ထွက်ငွေ';
  if (edited && prevItem) {
    recordAudit(
      'EDIT', 'transaction',
      `ပြင်ဆင်သည်: ${typeLbl} ${money(mmk(item))} (${item.category})`,
      `ယခင်: ${money(mmk(prevItem))} (${prevItem.category}, ${prevItem.date}) → အသစ်: ${money(mmk(item))} (${item.category}, ${item.date})`
    );
  } else {
    recordAudit('CREATE', 'transaction', `စာရင်းသစ်: ${typeLbl} ${money(mmk(item))} (${item.category})`, `ရက်စွဲ: ${item.date}${item.description ? ' · ' + item.description : ''}`);
  }

  if (item.type === 'expense') {
    const curM = item.date.slice(0, 7);
    const bAlerts = evaluateBudgetAlerts(records, budgets, curM);
    const hit = bAlerts.find(a => a.category === item.category);
    if (hit) {
      if (hit.level === 'over') {
        setTimeout(() => toast(`⚠️ သတိပေးချက်: ${hit.category} Budget ကျော်လွန်နေပါပြီ (${money(Math.abs(hit.remaining))} ကျော်)`), 400);
      } else {
        setTimeout(() => toast(`⚠️ သတိပေးချက်: ${hit.category} Budget ${hit.pct}% သုံးပြီး (ကျန်ငွေ: ${money(hit.remaining)})`), 400);
      }
    }
  }

  resetForm(); refresh();
  toast(edited ? 'ပြင်ပြီးပါပြီ' : 'သိမ်းပြီးပါပြီ');
};
$('cancelEdit').onclick = resetForm;

function renderReceiptPreview() {
  $('receiptPreview').classList.toggle('hidden', !pendingReceipt);
  if (pendingReceipt) {
    $('receiptThumb').src = pendingReceipt.data;
    $('receiptInfo').textContent = `${Math.ceil(pendingReceipt.bytes / 1024)} KB · ${pendingReceipt.width} × ${pendingReceipt.height}`;
  } else { $('receiptThumb').removeAttribute('src'); $('receiptInfo').textContent = ''; }
}
$('receiptFile').onchange = async e => {
  const file = e.target.files?.[0]; if (!file) return;
  const request = ++receiptRequest;
  receiptLoading = true; $('saveBtn').disabled = true; $('receiptStatus').textContent = 'ဓာတ်ပုံချုံ့နေပါသည်…';
  try { const receipt = await compressReceipt(file); if (request === receiptRequest) { pendingReceipt = receipt; renderReceiptPreview(); } }
  catch (err) { if (request === receiptRequest) alert(err.message); }
  finally { if (request === receiptRequest) { receiptLoading = false; $('saveBtn').disabled = false; $('receiptStatus').textContent = ''; e.target.value = ''; } }
};
$('removeReceipt').onclick = () => { receiptRequest++; receiptLoading = false; $('saveBtn').disabled = false; $('receiptStatus').textContent = ''; pendingReceipt = null; renderReceiptPreview(); };
function showReceipt(receipt) {
  $('receiptFull').src = receipt.data; $('receiptCaption').textContent = receipt.name;
  $('receiptDialog').showModal();
}
$('viewReceipt').onclick = () => { if (pendingReceipt) showReceipt(pendingReceipt); };
$('closeReceipt').onclick = () => { $('receiptDialog').close(); $('receiptFull').removeAttribute('src'); };


const newest = (a, b) => b.date.localeCompare(a.date) || String(b.id).localeCompare(String(a.id));

function filtered() {
  const q = $('search').value.toLowerCase().trim();
  const pType = $('periodType').value, pDate = $('periodDate').value || today(), pMonth = $('month').value;
  const k = $('filterType').value, c = $('filterCategory').value, acc = $('filterAccount')?.value || 'all';
  return live().filter(t =>
    matchPeriod(t.date, pType, pDate, pMonth) &&
    (k === 'all' || t.type === k) &&
    (c === 'all' || t.category === c) &&
    (acc === 'all' || t.accountId === acc) &&
    (!q || `${t.description} ${t.category} ${accountNameById(t.accountId)}`.toLowerCase().includes(q))
  ).sort(newest);
}

function renderSmartAlerts(all) {
  const td = today();
  const curMonth = td.slice(0, 7);
  const items = [];

  const bAlerts = evaluateBudgetAlerts(all, budgets, curMonth);
  bAlerts.forEach(a => {
    if (a.level === 'over') {
      items.push({
        cls: 'over',
        text: `Budget ကျော်လွန် (${a.category}): ${num(a.spent)} / ${money(a.limit)} (${money(Math.abs(a.remaining))} ကျော်)`,
        actionLabel: 'စစ်မည်',
        onClick: () => { showPage('list'); showSubPage('budget'); }
      });
    } else {
      items.push({
        cls: 'warn',
        text: `Budget သတိပေးချက် (${a.category}): ${a.pct}% သုံးပြီး · ကျန်ငွေ ${money(a.remaining)}`,
        actionLabel: 'စစ်မည်',
        onClick: () => { showPage('list'); showSubPage('budget'); }
      });
    }
  });

  const debtSched = getDebtSchedule(debts, td).filter(d => d.status === 'overdue' || d.status === 'due_today' || d.status === 'due_soon');
  debtSched.forEach(d => {
    const statusTxt = d.status === 'overdue' ? `${Math.abs(d.daysLeft)} ရက်လွန်` : (d.status === 'due_today' ? 'ယနေ့ဆပ်ရမည်' : `${d.daysLeft} ရက်အလို`);
    const dirTxt = d.type === 'payable' ? 'ပေးရန်' : 'ရရန်';
    items.push({
      cls: d.status === 'overdue' ? 'over' : 'warn',
      text: `အကြွေး Schedule (${dirTxt}): ${d.person} · ကျန် ${money(d.remaining)} (${statusTxt})`,
      actionLabel: 'ဆပ်ရန်',
      onClick: () => { showPage('list'); showSubPage('debt'); }
    });
  });

  $('smartAlertsCard').classList.toggle('hidden', items.length === 0);
  $('smartAlertsCount').textContent = `${items.length} ခု`;
  $('smartAlertsList').replaceChildren(...items.map(it => {
    const row = el('div', 'alert-item ' + it.cls);
    const txt = el('span', '', it.text);
    const btn = el('button', 'secondary small', it.actionLabel);
    btn.type = 'button';
    btn.onclick = it.onClick;
    row.append(txt, btn);
    return row;
  }));
}

function renderAll() {
  const all = live();
  const incTotal = all.filter(t => t.type === 'income').reduce((s, t) => s + mmk(t), 0);
  const expTotal = all.filter(t => t.type === 'expense').reduce((s, t) => s + mmk(t), 0);
  const totalBal = incTotal - expTotal;

  $('balance').textContent = money(totalBal);
  $('incomeTotal').textContent = money(incTotal);
  $('expenseTotal').textContent = money(expTotal);
  const overallFlow = cashFlow(all, accounts, '', '');
  if ($('accChips')) {
    const visibleChips = overallFlow.accounts.filter(a => a.name.toLowerCase() !== 'shwe wallet');
    $('accChips').replaceChildren(...visibleChips.map(a => {
      const chip = el('div', 'chip');
      chip.append(el('span', '', a.name), el('b', '', money(a.closing)));
      return chip;
    }));
  }

  renderSmartAlerts(all);

  const pType = $('periodType').value;
  $('periodDate').classList.toggle('hidden', pType !== 'day' && pType !== 'week');
  $('month').classList.toggle('hidden', pType !== 'month');

  const data = filtered();
  $('shownCount').textContent = getLanguage() === 'en' ? `${data.length} ${data.length === 1 ? 'entry' : 'entries'}` : data.length + ' ခု';
  $('list').replaceChildren(...data.map(t => {
    const row = el('div', 'tx'), left = el('div'), right = el('div', 'txright'), buttons = el('div', 'txbuttons');
    const foreign = t.currency === 'MMK' ? '' : ` · ${num(t.amount)} ${t.currency} × ${num(t.rate)}`;
    left.append(
      el('div', t.description ? 'txname user-content' : 'txname', t.description || t.category),
      el('div', 'muted', `${t.date} · ${t.category} · ${accountNameById(t.accountId)}${foreign}`)
    );
    const edit = el('button', 'secondary small', 'ပြင်'), del = el('button', 'danger small', 'ဖျက်');
    edit.onclick = () => startEdit(t.id); del.onclick = () => removeTx(t.id);
    buttons.append(edit, del);
    if (t.receipt) {
      const view = el('button', 'secondary small', 'ပြေစာကြည့်');
      view.onclick = () => showReceipt(t.receipt); buttons.prepend(view);
    }

    const amtCls = t.type === 'income' ? 'green' : 'red';
    const prefix = t.type === 'income' ? '+' : '−';
    right.append(el('div', 'txamount ' + amtCls, prefix + money(mmk(t))), buttons);
    row.append(left, right);
    return row;
  }));
  if (!data.length) $('list').append(el('div', 'empty', 'စာရင်းမရှိပါ'));

  const trashed = deletedRecords().sort((a, b) => (b.deletedAt || 0) - (a.deletedAt || 0));
  $('trashCount').textContent = String(trashed.length);
  $('trashList').replaceChildren(...trashed.map(t => {
    const row = el('div', 'tx'), left = el('div'), right = el('div', 'txright');
    left.append(
      el('div', 'txname user-content', t.description || t.category),
      el('div', 'muted', `${t.date} · ${t.category} · ${t.type === 'income' ? 'ဝင်ငွေ' : 'ထွက်ငွေ'}`)
    );
    const restoreBtn = el('button', 'success small', 'ပြန်ယူမည်');
    restoreBtn.type = 'button';
    restoreBtn.onclick = () => restoreDeletedTx(t.id, false);
    right.append(el('div', 'txamount ' + (t.type === 'income' ? 'green' : 'red'), money(mmk(t))), restoreBtn);
    row.append(left, right);
    return row;
  }));
  if (!trashed.length) $('trashList').append(el('div', 'empty', 'ဖျက်ထားသော စာရင်းမရှိပါ'));

  renderPlanPages(all);
  renderReportPage(all);
  renderAuditHistory();
  renderAccountManager();
  applyTranslations(document.body, getLanguage());
}

function renderPlanPages(all) {
  const td = today();
  const curMonth = td.slice(0, 7);
  $('budgetMonthPill').textContent = monthLabel(curMonth);
  const monthExp = all.filter(t => t.type === 'expense' && t.date.startsWith(curMonth));
  const spentByCat = {};
  monthExp.forEach(t => spentByCat[t.category] = (spentByCat[t.category] || 0) + mmk(t));

  const bAlerts = evaluateBudgetAlerts(all, budgets, curMonth);
  $('budgetAlertsBanner').replaceChildren(...bAlerts.map(a => {
    const box = el('div', 'alert-item ' + a.level);
    box.textContent = a.level === 'over'
      ? `⚠️ ${a.category} Budget ကျော်လွန်နေပါပြီ (${money(Math.abs(a.remaining))} ပိုသုံးထား)`
      : `⚠️ ${a.category} Budget ${a.pct}% သုံးပြီးပါပြီ (ကျန်ငွေ: ${money(a.remaining)})`;
    return box;
  }));

  const budEntries = Object.entries(budgets);
  $('budgetList').replaceChildren(...budEntries.map(([cat, limit]) => {
    const spent = spentByCat[cat] || 0;
    const remaining = limit - spent;
    const pct = Math.min(100, Math.round((spent / limit) * 100));
    const over = spent > limit;
    const warn = !over && pct >= 80;
    const bar = el('div', 'bar'), head = el('div'), track = el('div', 'track'), fill = el('i');
    if (over) fill.className = 'over'; else if (warn) fill.className = 'warn';
    fill.style.width = pct + '%';

    const leftLbl = el('span', '', `${cat} (${pct}%)`);
    const rightLbl = el('span', over ? 'red' : '', `${num(spent)} / ${money(limit)}`);
    head.append(leftLbl, rightLbl);
    track.append(fill);

    const remLine = el('div', 'muted', over ? `ကျော်လွန်ငွေ: ${money(Math.abs(remaining))}` : `Budget ကျန်ငွေ: ${money(remaining)}`);
    const actions = el('div', 'txbuttons');
    const delB = el('button', 'danger small', 'ဖျက်');
    delB.onclick = () => {
      const next = { ...budgets }; delete next[cat];
      if (!saveData(BUDKEY, next)) return;
      budgets = next;
      recordAudit('DELETE', 'budget', `Budget ဖျက်သည်: ${cat}`);
      renderAll();
    };
    actions.append(delB);

    bar.append(head, track, remLine, actions);
    return bar;
  }));
  if (!budEntries.length) $('budgetList').append(el('div', 'empty', 'Budget သတ်မှတ်ထားခြင်း မရှိသေးပါ'));

  $('goalsSummaryPill').textContent = `${goals.length} ခု`;
  $('goalList').replaceChildren(...goals.map(g => {
    const pct = Math.min(100, Math.round((g.saved / g.target) * 100));
    const rem = Math.max(0, g.target - g.saved);
    const bar = el('div', 'bar'), head = el('div'), track = el('div', 'track'), fill = el('i');
    fill.style.width = pct + '%';
    if (g.completed) fill.style.background = 'var(--green)';
    head.append(
      el('span', 'txname user-content', `${g.title} (${pct}%)${g.completed ? ' ✓' : ''}`),
      el('span', g.completed ? 'green' : '', `${num(g.saved)} / ${money(g.target)}`)
    );
    track.append(fill);
    const meta = el('div', 'muted', `${g.completed ? 'ရည်မှန်းချက် ပြည့်မြောက်ပါပြီ!' : 'လိုအပ်ငွေ: ' + money(rem)}${g.deadline ? ' · ရက်စွဲ: ' + g.deadline : ''}${g.note ? ' · ' + g.note : ''}`);
    const actions = el('div', 'txbuttons');
    const addBtn = el('button', 'success small', '+ စုငွေထည့်မည်');
    addBtn.onclick = () => openGoalAddDialog(g.id);
    const delBtn = el('button', 'danger small', 'ဖျက်');
    delBtn.onclick = () => {
      if (!confirm('ဤစုငွေပန်းတိုင်ကို ဖျက်မလား။')) return;
      const next = goals.filter(x => x.id !== g.id);
      if (!saveData(GOALKEY, next)) return;
      goals = next;
      recordAudit('DELETE', 'goal', `စုငွေပန်းတိုင် ဖျက်သည်: ${g.title}`);
      renderAll();
    };
    actions.append(addBtn, delBtn);
    bar.append(head, track, meta, actions);
    return bar;
  }));
  if (!goals.length) $('goalList').append(el('div', 'empty', 'စုငွေပန်းတိုင် သတ်မှတ်ထားခြင်း မရှိသေးပါ'));

  let payRem = 0, recRem = 0;
  debts.forEach(d => {
    const rem = Math.max(0, d.amount - (d.paid || 0));
    if (!d.settled) {
      if (d.type === 'payable') payRem += rem;
      else recRem += rem;
    }
  });
  $('totalPayable').textContent = money(payRem);
  $('totalReceivable').textContent = money(recRem);

  const schedule = getDebtSchedule(debts, td);
  $('debtScheduleCount').textContent = `${schedule.length} ခု`;
  $('debtScheduleList').replaceChildren(...schedule.map(s => {
    const row = el('div', 'schedule-row');
    const left = el('div');
    const statusBadge = s.status === 'overdue'
      ? `ရက်လွန် (${Math.abs(s.daysLeft)} ရက်)`
      : (s.status === 'due_today' ? 'ယနေ့ကျသင့်' : (s.status === 'due_soon' ? `${s.daysLeft} ရက်အလို` : `${s.daysLeft ?? '-'} ရက်ကျန်`));
    const pillCls = s.status === 'overdue' ? 'pill over' : (s.status === 'due_today' || s.status === 'due_soon' ? 'pill warn' : 'pill');
    left.append(
      el('div', 'txname user-content', `${s.person} (${s.type === 'payable' ? 'ပေးရန်' : 'ရရန်'})`),
      el('div', 'muted', `ကျသင့်ရက်: ${s.dueDate || 'မသတ်မှတ်'} · ကျန်ငွေ: ${money(s.remaining)}`)
    );
    const right = el('div', 'txbuttons');
    right.append(el('span', pillCls, statusBadge));
    const payNow = el('button', 'success small', 'ဆပ်မည်');
    payNow.onclick = () => settleDebtPartial(s.id);
    right.append(payNow);
    row.append(left, right);
    return row;
  }));
  if (!schedule.length) $('debtScheduleList').append(el('div', 'empty', 'ပေးဆပ်ရန် ကျန်ရှိသော အကြွေးမရှိပါ'));

  $('debtList').replaceChildren(...debts.map(d => {
    const rem = Math.max(0, d.amount - (d.paid || 0));
    const row = el('div', 'tx'), left = el('div'), right = el('div', 'txright'), btns = el('div', 'txbuttons');
    const badge = d.type === 'payable' ? 'ပေးရန်' : 'ရရန်';
    const debtName = el('div', 'txname user-content', d.person); debtName.append(el('span', '', ` (${badge})`));
    left.append(
      debtName,
      el('div', 'muted', `ကျသင့်ရက်: ${d.dueDate}${d.note ? ' · ' + d.note : ''}`),
      el('div', 'muted', `မူလ: ${money(d.amount)} | ဆပ်ပြီး: ${money(d.paid || 0)}`)
    );
    right.append(el('div', 'txamount ' + (d.type === 'payable' ? 'red' : 'green'), d.settled ? 'ရှင်းပြီး ✓' : 'ကျန်: ' + money(rem)));
    if (!d.settled) {
      const payBtn = el('button', 'success small', 'ဆပ်မည်');
      payBtn.onclick = () => settleDebtPartial(d.id);
      btns.append(payBtn);
    }
    const delBtn = el('button', 'danger small', 'ဖျက်');
    delBtn.onclick = () => {
      if (confirm('ဖျက်မလား။')) {
        const next = debts.filter(x => x.id !== d.id);
        if (!saveData(DEBTKEY, next)) return;
        debts = next;
        recordAudit('DELETE', 'debt', `အကြွေးစာရင်း ဖျက်သည်: ${d.person} (${money(d.amount)})`);
        renderAll();
      }
    };
    btns.append(delBtn);
    const history = el('details', 'payment-history');
    history.append(el('summary', '', `ဆပ်ခဲ့သည့် မှတ်တမ်းများ (${d.payments.length} ကြိမ်)`));
    if (d.legacyPaid > 0) history.append(el('p', 'note', `ယခင်ဆပ်ပြီးငွေ: ${money(d.legacyPaid)} — မူလဖိုင်တွင် တစ်ကြိမ်စီ၏ ရက်စွဲမပါပါ`));
    let runningPaid = d.legacyPaid;
    d.payments.forEach(payment => {
      runningPaid += payment.amount;
      const part = el('div', 'payment-row');
      part.append(el('b', '', `${payment.date} · ${money(payment.amount)}`),
        el('div', 'muted', `${payment.note || 'အကြွေးဆပ်မှတ်တမ်း'}`),
        el('div', 'muted', `ဆပ်ပြီး: ${money(runningPaid)} · ကျန်: ${money(Math.max(0, d.amount - runningPaid))}`));
      if (payment.transactionId && !live().some(t => String(t.id) === payment.transactionId)) part.append(el('div', 'note amber', 'ချိတ်ထားသော ဝင်/ထွက်ငွေစာရင်းကို ဖျက်ထားသည်။ Payment History ကို မဖျက်ပါ။'));
      history.append(part);
    });
    if (!d.payments.length && !d.legacyPaid) history.append(el('p', 'note', 'ဆပ်ခဲ့သည့် မှတ်တမ်း မရှိသေးပါ'));
    left.append(history);
    right.append(btns);
    row.append(left, right);
    return row;
  }));
  if (!debts.length) $('debtList').append(el('div', 'empty', 'အကြွေးစာရင်း မရှိသေးပါ'));
}

function renderReportPage(all) {
  const rp = $('reportPeriod').value;
  $('reportDateWrap').classList.toggle('hidden', rp !== 'day' && rp !== 'week');
  $('reportMonthWrap').classList.toggle('hidden', rp !== 'month');

  const rDate = $('reportDate').value || today();
  const rMonth = $('reportMonth').value;
  const rs = all.filter(t => matchPeriod(t.date, rp, rDate, rMonth)).sort(newest);

  const ri = rs.filter(t => t.type === 'income').reduce((s, t) => s + mmk(t), 0);
  const re = rs.filter(t => t.type === 'expense').reduce((s, t) => s + mmk(t), 0);
  $('reportIncome').textContent = money(ri);
  $('reportExpense').textContent = money(re);
  $('reportNet').textContent = money(ri - re);
  const [start, end] = periodBounds(rp, rDate, rMonth);
  const flow = cashFlow(all, accounts, start, end);
  $('savingsRate').textContent = flow.savingsRate === null ? 'မရှိသေးပါ' : num(flow.savingsRate) + '%';

  const afMonth = $('accFlowMonth') ? $('accFlowMonth').value : 'all';
  const [afStart, afEnd] = afMonth === 'all' ? ['', ''] : periodBounds('month', rDate, afMonth);
  const afFlow = cashFlow(all, accounts, afStart, afEnd);
  if ($('accFlowRange')) {
    $('accFlowRange').textContent = afMonth === 'all' ? 'ကာလအားလုံး စုစုပေါင်းစာရင်း' : `${monthLabel(afMonth)} အတွက် အကောင့်အလိုက် အစ/ပြောင်းလဲ/အဆုံး လက်ကျန်`;
  }
  if ($('accFlowBody')) {
    $('accFlowBody').replaceChildren(...afFlow.accounts.map(a => {
      const tr = el('tr');
      const netStr = a.change === 0 ? '0' : (a.change > 0 ? `+${num(a.change)}` : `−${num(Math.abs(a.change))}`);
      const netCls = a.change > 0 ? 'num green' : (a.change < 0 ? 'num red' : 'num muted');
      const actTd = el('td', 'num');
      const wrap = el('div', 'txbuttons');
      wrap.style.justifyContent = 'flex-end';
      const eBtn = el('button', 'secondary small', 'ပြင်');
      eBtn.type = 'button';
      eBtn.onclick = () => startEditFlowAccount(a.id);
      const dBtn = el('button', 'danger small', 'ဖျက်');
      dBtn.type = 'button';
      dBtn.onclick = () => removeAccount(a.id);
      wrap.append(eBtn, dBtn);
      actTd.append(wrap);
      tr.append(
        el('td', '', a.name),
        el('td', 'num', num(a.opening)),
        el('td', netCls, netStr),
        el('td', 'num', num(a.closing)),
        actTd
      );
      return tr;
    }));
  }
  $('savingsRate').classList.toggle('red', flow.savingsRate !== null && flow.savingsRate < 0);
  $('savingsNote').textContent = flow.savingsRate === null ? 'ဝင်ငွေမရှိသော ကာလတွင် Savings % မတွက်နိုင်ပါ။' : 'Savings % = (ဝင်ငွေ − ထွက်ငွေ) ÷ ဝင်ငွေ × 100';

  const targetMonth = (rp === 'month' && rMonth !== 'all') ? rMonth : today().slice(0, 7);
  const comp = compareMonthlyExpenses(all, targetMonth);
  $('compMonthsPill').textContent = comp.previousMonth ? `${comp.previousMonth} vs ${comp.currentMonth}` : comp.currentMonth;
  $('compPrevLabel').textContent = `ယခင်လ (${comp.previousMonth || '-'})`;
  $('compCurLabel').textContent = `ယခုလ (${comp.currentMonth})`;
  $('compPrevAmount').textContent = money(comp.previousTotal);
  $('compCurAmount').textContent = money(comp.currentTotal);

  if (comp.pctChange === null) {
    $('compSummaryText').textContent = comp.currentTotal > 0
      ? `ယခင်လတွင် အသုံးစရိတ် မှတ်တမ်းမရှိပါ။ ယခုလ စုစုပေါင်း ${money(comp.currentTotal)} သုံးစွဲထားပါသည်။`
      : 'နှိုင်းယှဉ်ရန် အသုံးစရိတ် မှတ်တမ်း မရှိသေးပါ။';
    $('compSummaryText').className = 'note';
  } else {
    const absDiff = Math.abs(comp.diff);
    const absPct = Math.abs(Math.round(comp.pctChange));
    if (comp.diff > 0) {
      $('compSummaryText').textContent = `ယခင်လထက် ${money(absDiff)} (+${absPct}%) ပိုမိုသုံးစွဲထားပါသည်။`;
      $('compSummaryText').className = 'note red';
    } else if (comp.diff < 0) {
      $('compSummaryText').textContent = `ယခင်လထက် ${money(absDiff)} (−${absPct}%) လျှော့ချနိုင်ခဲ့ပါသည်။`;
      $('compSummaryText').className = 'note green';
    } else {
      $('compSummaryText').textContent = 'ယခင်လနှင့် အသုံးစရိတ် တူညီနေပါသည်။';
      $('compSummaryText').className = 'note';
    }
  }

  $('compCategoryList').replaceChildren(...comp.categories.slice(0, 6).map(c => {
    const row = el('div', 'comp-row');
    const diffStr = c.diff === 0 ? '0' : (c.diff > 0 ? `+${num(c.diff)}` : `−${num(Math.abs(c.diff))}`);
    const cls = c.diff > 0 ? 'red' : (c.diff < 0 ? 'green' : 'muted');
    row.append(
      el('span', '', c.category),
      el('span', cls, `${num(c.current)} (${diffStr})`)
    );
    return row;
  }));

  const byCat = {};
  rs.filter(t => t.type === 'expense').forEach(t => byCat[t.category] = (byCat[t.category] || 0) + mmk(t));
  $('catBars').replaceChildren(...Object.entries(byCat).sort((a, b) => b[1] - a[1]).map(([name, v]) => {
    const bar = el('div', 'bar'), head = el('div'), track = el('div', 'track'), fill = el('i');
    head.append(el('span', '', name), el('span', '', `${money(v)} (${Math.round(v / re * 100)}%)`));
    fill.style.width = (v / re * 100) + '%'; track.append(fill); bar.append(head, track);
    return bar;
  }));
  if (!re) $('catBars').append(el('div', 'empty', 'အသုံးစရိတ် မရှိသေးပါ'));

  const table = el('table'), header = el('tr');
  header.append(...['ရက်စွဲ', 'အမျိုးအစားခွဲ', 'အကောင့်', 'အကြောင်းအရာ', 'ဝင်ငွေ', 'ထွက်ငွေ'].map(h => el('th', '', h)));
  table.append(header, ...rs.map(t => {
    const tr = el('tr');
    tr.append(el('td', '', t.date),
      el('td', 'user-content', t.category), el('td', '', accountNameById(t.accountId)), el('td', 'user-content', t.description),
      el('td', '', t.type === 'income' ? num(mmk(t)) : ''),
      el('td', '', t.type === 'expense' ? num(mmk(t)) : ''));
    return tr;
  }));
  $('printDetail').replaceChildren(el('h2', '', 'အသေးစိတ် မှတ်တမ်း'), table);
}

function renderAuditHistory() {
  $('auditCountPill').textContent = `${auditLog.length} ခု`;
  $('auditHistoryList').replaceChildren(...auditLog.map(entry => {
    const row = el('div', 'audit-row');
    const meta = el('div', 'audit-meta');
    const badge = el('span', 'audit-badge ' + entry.action, entry.action);
    const timeStr = new Date(entry.timestamp).toLocaleString();
    meta.append(badge, el('span', '', timeStr));
    row.append(meta, el('div', 'txname user-content', entry.summary));
    if (entry.details) row.append(el('div', 'muted user-content', entry.details));
    return row;
  }));
  if (!auditLog.length) $('auditHistoryList').append(el('div', 'empty', 'ပြင်ဆင်မှု မှတ်တမ်း မရှိသေးပါ'));
}

let editAccountId = null;

function resetAccountForm() {
  editAccountId = null;
  if ($('accountForm')) $('accountForm').reset();
  if ($('accInitInput')) $('accInitInput').value = '0';
  if ($('saveAccBtn')) $('saveAccBtn').textContent = 'အကောင့် သိမ်းမည်';
  if ($('cancelAccEditBtn')) $('cancelAccEditBtn').classList.add('hidden');
}

function startEditAccount(id) {
  const acc = accounts.find(a => a.id === id);
  if (!acc) return;
  editAccountId = id;
  $('accNameInput').value = acc.name;
  $('accTypeInput').value = acc.type || 'Wallet';
  $('accInitInput').value = String(acc.initBalance || 0);
  $('saveAccBtn').textContent = 'အကောင့် ပြင်ဆင်ချက် သိမ်းမည်';
  $('cancelAccEditBtn').classList.remove('hidden');
  applyTranslations($('accountForm'), getLanguage());
}

function removeAccount(id) {
  if (accounts.length <= 1) return alert('အနည်းဆုံး အကောင့် ၁ ခု ရှိရပါမည်');
  const inUse = records.some(t => !t.deleted && t.accountId === id);
  if (inUse) return alert('စာရင်းရှိနေသော အကောင့်ကို ဖျက်၍မရပါ။ စာရင်းနှင့် recurring များကို အရင်ပြင်ပါ။');
  const target = accounts.find(a => a.id === id);
  if (!target || !confirm('ဤအကောင့်ကို ဖျက်မလား။')) return;
  const next = accounts.filter(a => a.id !== id);
  if (!saveData(ACCKEY, next)) return;
  accounts = next;
  if (editAccountId === id) resetAccountForm();
  recordAudit('DELETE', 'account', `အကောင့် ဖျက်သည်: ${target.name}`);
  refresh();
  toast('အကောင့် ဖျက်ပြီးပါပြီ');
}

function renderAccountManager() {
  const listEl = $('accountsManageList');
  if (!listEl) return;
  if ($('accountsCountPill')) $('accountsCountPill').textContent = `${accounts.length} ခု`;
  const typeLabels = {
    'Cash': 'ငွေသား (Cash)',
    'Wallet': 'မိုဘိုင်းပိုက်ဆံအိတ် (Wallet)',
    'Bank Card': 'ဘဏ်ကတ် (Bank Card)',
    'Bank Account': 'ဘဏ်အကောင့် (Bank Account)'
  };
  const flowMap = new Map(cashFlow(live(), accounts, '', '').accounts.map(r => [r.id, r]));
  listEl.replaceChildren(...accounts.map(acc => {
    const row = el('div', 'acc-item');
    const left = el('div');
    const bal = flowMap.get(acc.id)?.closing ?? acc.initBalance;
    left.append(
      el('div', 'txname user-content', acc.name),
      el('div', 'acc-meta', getLanguage() === 'en' ? `${acc.type} · Opening: ${money(acc.initBalance)} · Balance: ${money(bal)}` : `${typeLabels[acc.type] || acc.type} · ကနဦး: ${money(acc.initBalance)} · လက်ကျန်: ${money(bal)}`)
    );
    const btns = el('div', 'txbuttons');
    const editBtn = el('button', 'secondary small', 'ပြင်');
    editBtn.type = 'button';
    editBtn.onclick = () => startEditAccount(acc.id);
    const delBtn = el('button', 'danger small', 'ဖျက်');
    delBtn.type = 'button';
    delBtn.onclick = () => removeAccount(acc.id);
    btns.append(editBtn, delBtn);
    row.append(left, btns);
    return row;
  }));
}

if ($('accountForm')) {
  $('accountForm').onsubmit = e => {
    e.preventDefault();
    const name = $('accNameInput').value.trim();
    const type = $('accTypeInput').value;
    const initBalance = Number($('accInitInput').value) || 0;
    if (!name) return;
    const dup = accounts.find(a => a.name.toLowerCase() === name.toLowerCase() && a.id !== editAccountId);
    if (dup) return alert('တူညီသော အကောင့်အမည် ရှိနေပါသည်');

    let next;
    if (editAccountId) {
      next = accounts.map(a => a.id === editAccountId ? { ...a, name, type, initBalance } : a);
      if (!saveData(ACCKEY, next)) return;
      accounts = next;
      recordAudit('EDIT', 'account', `အကောင့် ပြင်ဆင်သည်: ${name} (${type})`);
      toast('အကောင့် ပြင်ပြီးပါပြီ');
    } else {
      const newAcc = normalizeAccount({ id: uid('acc'), name, type, initBalance });
      if (!newAcc) return;
      next = [...accounts, newAcc];
      if (!saveData(ACCKEY, next)) return;
      accounts = next;
      recordAudit('CREATE', 'account', `အကောင့်အသစ် ထည့်သည်: ${name} (${type})`);
      toast('အကောင့် သိမ်းပြီးပါပြီ');
    }
    resetAccountForm();
    refresh();
  };
}
if ($('cancelAccEditBtn')) $('cancelAccEditBtn').onclick = resetAccountForm;

let editFlowAccId = null;

function resetFlowAccountForm() {
  editFlowAccId = null;
  if ($('flowAccForm')) {
    $('flowAccForm').reset();
    $('flowAccForm').classList.add('hidden');
  }
  if ($('flowAccInit')) $('flowAccInit').value = '0';
  if ($('flowAccSaveBtn')) $('flowAccSaveBtn').textContent = 'ဇယားကွက် သိမ်းမည်';
}

function startEditFlowAccount(id) {
  const acc = accounts.find(a => a.id === id);
  if (!acc || !$('flowAccForm')) return;
  editFlowAccId = id;
  $('flowAccName').value = acc.name;
  $('flowAccType').value = acc.type || 'Wallet';
  $('flowAccInit').value = String(acc.initBalance || 0);
  $('flowAccSaveBtn').textContent = 'ဇယားကွက် ပြင်ဆင်ချက် သိမ်းမည်';
  $('flowAccForm').classList.remove('hidden');
  applyTranslations($('flowAccForm'), getLanguage());
}

if ($('toggleFlowAccAddBtn')) {
  $('toggleFlowAccAddBtn').onclick = () => {
    if (!$('flowAccForm')) return;
    const isHidden = $('flowAccForm').classList.contains('hidden');
    resetFlowAccountForm();
    if (isHidden) {
      $('flowAccForm').classList.remove('hidden');
      applyTranslations($('flowAccForm'), getLanguage());
    }
  };
}

if ($('flowAccCancelBtn')) $('flowAccCancelBtn').onclick = resetFlowAccountForm;

if ($('flowAccForm')) {
  $('flowAccForm').onsubmit = e => {
    e.preventDefault();
    const name = $('flowAccName').value.trim();
    const type = $('flowAccType').value;
    const initBalance = Number($('flowAccInit').value) || 0;
    if (!name) return;
    const dup = accounts.find(a => a.name.toLowerCase() === name.toLowerCase() && a.id !== editFlowAccId);
    if (dup) return alert('တူညီသော အကောင့်အမည် ရှိနေပါသည်');

    let next;
    if (editFlowAccId) {
      next = accounts.map(a => a.id === editFlowAccId ? { ...a, name, type, initBalance } : a);
      if (!saveData(ACCKEY, next)) return;
      accounts = next;
      recordAudit('EDIT', 'account', `အကောင့် ပြင်ဆင်သည်: ${name} (${type})`);
      toast('အကောင့် ပြင်ပြီးပါပြီ');
    } else {
      const newAcc = normalizeAccount({ id: uid('acc'), name, type, initBalance });
      if (!newAcc) return;
      next = [...accounts, newAcc];
      if (!saveData(ACCKEY, next)) return;
      accounts = next;
      recordAudit('CREATE', 'account', `အကောင့်အသစ် ထည့်သည်: ${name} (${type})`);
      toast('အကောင့် သိမ်းပြီးပါပြီ');
    }
    resetFlowAccountForm();
    refresh();
  };
}



function refresh() {
  const all = live();
  const months = [...new Set([today().slice(0, 7), ...all.map(t => t.date.slice(0, 7))])].sort().reverse();
  const monthItems = [['all', 'လအားလုံး'], ...months.map(m => [m, monthLabel(m)])];
  setOptions($('month'), monthItems, $('month').value, today().slice(0, 7));
  setOptions($('reportMonth'), monthItems, $('reportMonth').value, today().slice(0, 7));
  setOptions($('accFlowMonth'), monthItems, $('accFlowMonth')?.value || today().slice(0, 7), today().slice(0, 7));

  const firstAccId = accounts[0]?.id || DEFAULT_ACCOUNT_ID;
  setOptions($('filterAccount'), [['all', 'အကောင့် အားလုံး'], ...accounts.map(a => [a.id, a.name])], $('filterAccount')?.value || 'all', 'all');
  syncAccountSuggestions();
  setOptions($('paymentAccountId'), accounts.map(a => [a.id, a.name]), $('paymentAccountId')?.value || firstAccId, firstAccId);

  const allCats = [...new Set([...CATS.income, ...CATS.expense, ...all.map(t => t.category)])];
  setOptions($('filterCategory'), [['all', 'အမျိုးအစားခွဲ အားလုံး'], ...allCats.map(c => [c, c])], $('filterCategory').value, 'all');
  setOptions($('budgetCat'), CATS.expense.map(c => [c, c]), $('budgetCat').value, CATS.expense[0]);
  renderAll();
}

$('budgetForm').onsubmit = e => {
  e.preventDefault();
  const cat = $('budgetCat').value;
  const lim = Number($('budgetLimit').value);
  if (!(lim > 0)) return;
  const next = { ...budgets, [cat]: lim };
  if (!saveData(BUDKEY, next)) return; budgets = next; $('budgetLimit').value = '';
  recordAudit('UPDATE', 'budget', `Budget သတ်မှတ်သည်: ${cat} (${money(lim)})`);
  renderAll(); toast('Budget သိမ်းပြီးပါပြီ');
};

$('goalForm').onsubmit = e => {
  e.preventDefault();
  const title = $('goalTitle').value.trim();
  const target = Number($('goalTarget').value);
  const initial = Math.max(0, Number($('goalInitial').value) || 0);
  const deadline = $('goalDeadline').value;
  const note = $('goalNote').value.trim();
  if (!title || !(target > 0)) return;
  const g = normalizeGoal({ id: uid('goal'), title, target, saved: initial, deadline, note, contributions: [] });
  if (!g) return;
  const next = [g, ...goals];
  if (!saveData(GOALKEY, next)) return;
  goals = next;
  $('goalForm').reset();
  recordAudit('CREATE', 'goal', `စုငွေပန်းတိုင် အသစ်: ${title} (${money(target)})`);
  renderAll(); toast('စုငွေပန်းတိုင် သိမ်းပြီးပါပြီ');
};

let activeGoalId = null;
function openGoalAddDialog(id) {
  const g = goals.find(x => x.id === id);
  if (!g) return;
  activeGoalId = id;
  $('goalAddForm').reset();
  $('goalAddTitle').textContent = `${g.title} — စုငွေထည့်မည်`;
  $('goalAddProgress').textContent = `လက်ရှိ: ${money(g.saved)} / ရည်မှန်း: ${money(g.target)}`;
  $('goalAddDate').value = today();
  $('goalAddDialog').showModal();
}
$('cancelGoalAdd').onclick = () => { $('goalAddDialog').close(); activeGoalId = null; };
$('goalAddForm').onsubmit = e => {
  e.preventDefault();
  const g = goals.find(x => x.id === activeGoalId);
  if (!g) return;
  try {
    const amt = Number($('goalAddAmount').value);
    const dt = $('goalAddDate').value;
    const note = $('goalAddNote').value.trim();
    const updated = addGoalContribution(g, amt, dt, note);
    const next = goals.map(x => x.id === g.id ? updated : x);
    if (!saveData(GOALKEY, next)) return;
    goals = next;
    recordAudit('UPDATE', 'goal', `စုငွေထည့်သည်: ${g.title} (+${money(amt)})`, `စုစုပေါင်း: ${money(updated.saved)} / ${money(updated.target)}`);
    $('goalAddDialog').close(); activeGoalId = null;
    renderAll(); toast(updated.completed ? '🎉 စုငွေပန်းတိုင် ပြည့်မြောက်ပါပြီ!' : 'စုငွေထည့်ပြီးပါပြီ');
  } catch (err) { alert(err.message); }
};

$('debtForm').onsubmit = e => {
  e.preventDefault();
  const dtype = document.querySelector('input[name=debtType]:checked').value;
  const person = $('debtPerson').value.trim();
  const amount = Number($('debtAmount').value);
  const dueDate = $('debtDue').value;
  const note = $('debtNote').value.trim();
  if (!person || !(amount > 0)) return;

  const before = debts;
  debts = [normalizeDebt({ id: uid('debt'), type: dtype, person, amount, paid: 0, dueDate, note, payments: [] }), ...debts];
  if (!saveDebt()) { debts = before; return; } $('debtForm').reset(); $('debtDue').value = today();
  recordAudit('CREATE', 'debt', `အကြွေးစာရင်း အသစ်: ${person} (${money(amount)})`, `ကျသင့်ရက်: ${dueDate}`);
  renderAll(); toast('အကြွေးစာရင်း သိမ်းပြီးပါပြီ');
};

let payingDebtId = null;
function settleDebtPartial(id) {
  const d = debts.find(x => x.id === id); if (!d || d.settled) return;
  payingDebtId = id; $('paymentForm').reset();
  $('paymentTitle').textContent = `${d.person} — ${d.type === 'payable' ? 'ဆပ်မည်' : 'လက်ခံမည်'}`;
  $('paymentRemaining').textContent = 'ကျန်ငွေ: ' + money(d.amount - d.paid);
  $('paymentAmount').value = d.amount - d.paid; $('paymentAmount').max = d.amount - d.paid;
  const firstAccId = accounts[0]?.id || DEFAULT_ACCOUNT_ID;
  setOptions($('paymentAccountId'), accounts.map(a => [a.id, a.name]), firstAccId, firstAccId);
  $('paymentDate').value = today(); $('paymentLedger').checked = true;
  $('paymentDialog').showModal();
}
$('cancelPayment').onclick = () => { $('paymentDialog').close(); payingDebtId = null; };
$('paymentForm').onsubmit = e => {
  e.preventDefault();
  const d = debts.find(x => x.id === payingDebtId); if (!d) return;
  const linked = $('paymentLedger').checked;
  const payAccId = $('paymentAccountId')?.value || accounts[0]?.id || DEFAULT_ACCOUNT_ID;
  const payment = { id: uid('payment'), amount: Number($('paymentAmount').value), date: $('paymentDate').value,
    accountId: payAccId, accountName: accountNameById(payAccId), note: $('paymentNote').value.trim(), createdAt: Date.now(), transactionId: linked ? uid('tx') : '' };
  try {
    const updated = addDebtPayment(d, payment);
    const nextDebts = debts.map(x => x.id === d.id ? updated : x);
    let nextRecords = records;
    if (linked) {
      const payable = d.type === 'payable';
      const tx = normalizeTx({ id: payment.transactionId, debtPaymentId: payment.id, type: payable ? 'expense' : 'income',
        accountId: payAccId, category: payable ? 'အကြွေးဆပ်' : 'အကြွေးပြန်ရ', description: `${d.person} (${payable ? 'အကြွေးဆပ်' : 'အကြွေးပြန်ရ'})`,
        amount: payment.amount, currency: 'MMK', rate: 1, date: payment.date, createdAt: payment.createdAt, updatedAt: Date.now() });
      nextRecords = [...records, tx];
    }
    commitBundleSync([[DEBTKEY, nextDebts], [KEY, nextRecords]]);
    debts = nextDebts; records = nextRecords;
    recordAudit('UPDATE', 'debt', `အကြွေးဆပ်မှတ်တမ်း: ${d.person} (${money(payment.amount)})`, `ရက်စွဲ: ${payment.date}`);
    $('paymentDialog').close(); payingDebtId = null; refresh(); toast('ပေးဆပ်မှတ်တမ်း သိမ်းပြီးပါပြီ');
  } catch (err) { alert('သိမ်း၍မရပါ: ' + err.message); }
};


['search', 'periodType', 'periodDate', 'month', 'filterType', 'filterAccount', 'filterCategory', 'reportPeriod', 'reportDate', 'reportMonth', 'accFlowMonth']
  .forEach(id => $(id).addEventListener(id === 'search' ? 'input' : 'change', renderAll));

$('resetFilters').onclick = () => {
  $('search').value = ''; $('periodType').value = 'month'; $('periodDate').value = today();
  $('month').value = today().slice(0, 7); $('filterType').value = 'all';
  $('filterAccount').value = 'all'; $('filterCategory').value = 'all'; renderAll();
};

async function downloadBlob(blob, name) {
  try {
    const result = await saveToDownloadsFolder(blob, name);
    toast(result.saved ? `ဖိုင်သိမ်းပြီးပါပြီ: ${result.path || name}` : 'Download စတင်ပေးထားပါသည်။ ဖုန်း၏ Downloads ကို စစ်ပါ။');
    return result;
  } catch (err) {
    if (err.code === 'CANCELLED' || err.name === 'AbortError') toast('ဖိုင်သိမ်းခြင်း ပယ်ဖျက်ထားပါသည်');
    else alert('ဖိုင်သိမ်း၍မရပါ: ' + err.message);
    return null;
  }
}

$('csvBtn').onclick = () => {
  const cell = value => {
    let text = String(value ?? '');
    if (typeof value === 'string' && /^[=+\-@\t\r]/.test(text)) text = "'" + text;
    return '"' + text.replace(/"/g, '""') + '"';
  };
  const rows = [['Date', 'Type', 'Category', 'Description', 'Amount', 'Currency', 'Rate', 'MMK Equivalent'],
    ...filtered().map(t => [t.date, t.type, t.category, t.description, t.amount, t.currency, t.rate, mmk(t)])];
  downloadBlob(new Blob(['\ufeff' + rows.map(r => r.map(cell).join(',')).join('\r\n')], { type: 'text/csv;charset=utf-8' }), `shwe-wallet-${today()}.csv`);
};

function exportExcel(txList, filename) {
  if (!window.XLSX) return alert('Excel ထုတ်ရန် အင်တာနက် ခေတ္တဖွင့်ပြီး App ကို ပြန်ဖွင့်ပေးပါ');
  const dataRows = txList.map(t => ({
    'Date': t.date,
    'Type': t.type === 'income' ? translateText('ဝင်ငွေ') : translateText('ထွက်ငွေ'),
    'Category': t.category,
    'Description': t.description,
    'Amount': t.amount,
    'Currency': t.currency,
    'Exchange rate': t.rate,
    'MMK equivalent': mmk(t)
  }));
  const ws = window.XLSX.utils.json_to_sheet(dataRows);
  const wb = window.XLSX.utils.book_new();
  window.XLSX.utils.book_append_sheet(wb, ws, 'Transactions');
  const wbout = window.XLSX.write(wb, { bookType: 'xlsx', type: 'array' });
  downloadBlob(new Blob([wbout], { type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' }), filename);
}

$('excelBtn').onclick = () => exportExcel(filtered(), `shwe-wallet-records-${today()}.xlsx`);
$('reportExcelBtn').onclick = () => {
  const rp = $('reportPeriod').value, rDate = $('reportDate').value || today(), rMonth = $('reportMonth').value;
  const rs = live().filter(t => matchPeriod(t.date, rp, rDate, rMonth)).sort(newest);
  exportExcel(rs, `shwe-wallet-report-${rp}-${today()}.xlsx`);
};

$('pdfBtn').onclick = async () => {
  const btn = $('pdfBtn');
  const filename = `shwe-wallet-report-${today()}.pdf`;
  if (!window.html2pdf) {
    if (!isNative()) return window.print();
    return alert('PDF ထုတ်ရန် အင်တာနက် ခေတ္တဖွင့်ပြီး App ကို ပြန်ဖွင့်ပေးပါ');
  }
  btn.disabled = true; const origText = btn.textContent; btn.textContent = 'PDF ပြင်ဆင်နေပါသည်...';
  try {
    const wrap = document.createElement('div');
    wrap.style.cssText = 'padding:18px;background:#fff;color:#0f172a;font-family:system-ui,"Pyidaungsu","Noto Sans Myanmar",sans-serif;width:720px;';
    wrap.innerHTML = `
      <div style="border-bottom:2px solid #172554;padding-bottom:10px;margin-bottom:14px;display:flex;justify-content:space-between;align-items:center;">
        <div><h1 style="margin:0;font-size:20px;color:#172554;">Shwe Wallet — အသုံးစာရင်း အစီရင်ခံစာ</h1></div>
        <div style="font-size:12px;color:#64748b;">ထုတ်ယူသည့်ရက်: ${today()}</div>
      </div>
      <div style="display:flex;gap:12px;margin-bottom:16px;">
        <div style="flex:1;border:1px solid #cbd5e1;border-radius:8px;padding:10px;"><div style="font-size:12px;color:#64748b;">စုစုပေါင်း ဝင်ငွေ</div><div style="font-size:16px;font-weight:700;color:#15803d;">${$('reportIncome').textContent}</div></div>
        <div style="flex:1;border:1px solid #cbd5e1;border-radius:8px;padding:10px;"><div style="font-size:12px;color:#64748b;">စုစုပေါင်း ထွက်ငွေ</div><div style="font-size:16px;font-weight:700;color:#dc2626;">${$('reportExpense').textContent}</div></div>
        <div style="flex:1;border:1px solid #cbd5e1;border-radius:8px;padding:10px;"><div style="font-size:12px;color:#64748b;">အသားတင် လက်ကျန်</div><div style="font-size:16px;font-weight:700;color:#172554;">${$('reportNet').textContent}</div></div>
      </div>
      <p>Savings: ${$('savingsRate').textContent}</p>
      <div style="margin-bottom:16px;"><h3 style="font-size:14px;margin:0 0 8px;color:#172554;">အသုံးစရိတ် Category အလိုက်</h3>${$('catBars').innerHTML}</div>
      <div>${$('printDetail').innerHTML}</div>`;
    wrap.querySelectorAll('table').forEach(t => { t.style.width = '100%'; t.style.borderCollapse = 'collapse'; t.style.fontSize = '11px'; });
    wrap.querySelectorAll('th,td').forEach(c => { c.style.border = '1px solid #cbd5e1'; c.style.padding = '5px'; });
    wrap.querySelectorAll('th').forEach(h => { h.style.background = '#f1f5f9'; });
    const opt = { margin: 10, filename, image: { type: 'jpeg', quality: 0.98 }, html2canvas: { scale: 2, useCORS: true }, jsPDF: { unit: 'mm', format: 'a4', orientation: 'portrait' } };
    const pdfBlob = await window.html2pdf().set(opt).from(wrap).outputPdf('blob');
    await downloadBlob(pdfBlob, filename);
  } catch (err) {
    if (!isNative()) window.print(); else alert('PDF ထုတ်ရာတွင် အဆင်မပြေပါ: ' + err.message);
  } finally { btn.disabled = false; btn.textContent = origText; }
};

function showLastBackup() {
  const data = loadData(BACKUPKEY, null);
  if (data && typeof data === 'object') $('lastBackup').textContent = `${data.confirmed ? 'နောက်ဆုံး သိမ်းပြီး' : 'နောက်ဆုံး Download တောင်းဆို'}: ${data.at}`;
  else $('lastBackup').textContent = data ? 'နောက်ဆုံး Backup: ' + data : 'Backup မလုပ်ရသေးပါ';
}
const BACKUP_FORMAT = 'iris-finance-encrypted-backup';
const BACKUP_KDF_ITERATIONS = 310000;
const bytesToBase64 = bytes => {
  let binary = ''; const data = new Uint8Array(bytes);
  for (let i = 0; i < data.length; i += 0x8000) binary += String.fromCharCode(...data.subarray(i, i + 0x8000));
  return btoa(binary);
};
const base64ToBytes = value => Uint8Array.from(atob(value), c => c.charCodeAt(0));
async function encryptBackup(payload, password) {
  if (!globalThis.crypto?.subtle || !globalThis.crypto?.getRandomValues) throw new Error('ဤဖုန်းတွင် လုံခြုံသော encryption မရနိုင်ပါ');
  const encoder = new TextEncoder(), salt = crypto.getRandomValues(new Uint8Array(16)), iv = crypto.getRandomValues(new Uint8Array(12));
  const material = await crypto.subtle.importKey('raw', encoder.encode(password), 'PBKDF2', false, ['deriveKey']);
  const key = await crypto.subtle.deriveKey({ name: 'PBKDF2', salt, iterations: BACKUP_KDF_ITERATIONS, hash: 'SHA-256' }, material,
    { name: 'AES-GCM', length: 256 }, false, ['encrypt']);
  const encrypted = await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, encoder.encode(JSON.stringify(payload)));
  return JSON.stringify({ format: BACKUP_FORMAT, version: 1, cipher: 'AES-GCM', kdf: 'PBKDF2-SHA256', iterations: BACKUP_KDF_ITERATIONS,
    salt: bytesToBase64(salt), iv: bytesToBase64(iv), ciphertext: bytesToBase64(encrypted) }, null, 2);
}
async function decodeBackup(text, password) {
  const parsed = JSON.parse(text);
  if (parsed?.format !== BACKUP_FORMAT) return parsed;
  if (parsed.version !== 1 || parsed.cipher !== 'AES-GCM' || parsed.kdf !== 'PBKDF2-SHA256' ||
      !Number.isInteger(parsed.iterations) || parsed.iterations < 100000 || parsed.iterations > 1000000 ||
      typeof parsed.salt !== 'string' || typeof parsed.iv !== 'string' || typeof parsed.ciphertext !== 'string') {
    throw new Error('Encrypted backup ဖိုင်ပုံစံ မမှန်ပါ');
  }
  if (!password) throw new Error('Encrypted backup ကို ပြန်ဖွင့်ရန် password ထည့်ပါ');
  if (!globalThis.crypto?.subtle) throw new Error('ဤဖုန်းတွင် လုံခြုံသော decryption မရနိုင်ပါ');
  try {
    const salt = base64ToBytes(parsed.salt), iv = base64ToBytes(parsed.iv), ciphertext = base64ToBytes(parsed.ciphertext);
    if (salt.length !== 16 || iv.length !== 12 || ciphertext.length < 16) throw new Error('invalid encrypted data');
    const material = await crypto.subtle.importKey('raw', new TextEncoder().encode(password), 'PBKDF2', false, ['deriveKey']);
    const key = await crypto.subtle.deriveKey({ name: 'PBKDF2', salt, iterations: parsed.iterations, hash: 'SHA-256' }, material,
      { name: 'AES-GCM', length: 256 }, false, ['decrypt']);
    const plaintext = await crypto.subtle.decrypt({ name: 'AES-GCM', iv }, key, ciphertext);
    return JSON.parse(new TextDecoder().decode(plaintext));
  } catch { throw new Error('Password မှားနေသည် သို့မဟုတ် backup ဖိုင် ပျက်စီး/ပြုပြင်ထားသည်'); }
}
$('backupBtn').onclick = async () => {
  const button = $('backupBtn'); button.disabled = true;
  const password = $('backupPassword').value, confirmPassword = $('backupPasswordConfirm').value;
  try {
    if (password.length < 8) throw new Error('Backup password ကို အနည်းဆုံး ၈ လုံး ထည့်ပါ');
    if (password !== confirmPassword) throw new Error('Password နှစ်ခု မတူပါ');
    const payload = { app: 'Shwe Wallet', version: 8, exportedAt: new Date().toISOString(), accounts, transactions: records, budgets, debts, goals, auditLog,
      preferences: { autoLockMs: autoLockMs(), rates: savedRates() } };
    const encryptedText = await encryptBackup(payload, password);
    const stamp = new Date().toISOString().replace(/[:.]/g, '-');
    const result = await downloadBlob(new Blob([encryptedText], { type: 'application/json' }), `shwe-wallet-backup-${stamp}.json`);
    if (result) {
      saveData(BACKUPKEY, { at: new Date().toLocaleString(), confirmed: !!result.saved });
      recordAudit('BACKUP', 'system', 'Encrypted Backup ဖိုင် ထုတ်ယူသည်');
      showLastBackup(); renderAuditHistory();
    }
  } catch (err) { alert('Backup ပြုလုပ်၍မရပါ: ' + err.message); }
  finally { $('backupPassword').value = $('backupPasswordConfirm').value = ''; button.disabled = false; }
};
$('restoreBtn').onclick = () => $('restoreFile').click();
$('restoreFile').onchange = async e => {
  const file = e.target.files?.[0]; if (!file) return;
  try {
    if (file.size > 30 * 1024 * 1024) throw new Error('Backup ဖိုင်သည် 30 MB ထက် မကြီးရပါ');
    const json = await decodeBackup(await file.text(), $('restorePassword').value), source = Array.isArray(json) ? json : json.transactions;
    if (!Array.isArray(source)) throw new Error('transactions စာရင်း မပါပါ');
    const rawItems = source.filter(t => t && t.type !== 'transfer');
    const items = rawItems.map((t, i) => normalizeTx(t, 'import-' + Date.now() + '-' + i));
    if (items.some(t => !t)) throw new Error('စာရင်းအချို့ မမှန်ပါ');
    if (rawItems.some(t => t.receipt && !normalizeReceipt(t.receipt))) throw new Error('ပြေစာဓာတ်ပုံ အချက်အလက် မမှန်ပါ');
    let nextAccounts = accounts, nextBudgets = budgets, nextDebts = debts, nextGoals = goals;
    if (Array.isArray(json.accounts)) {
      const map = new Map(accounts.map(a => [a.id, a]));
      json.accounts.map((a, i) => normalizeAccount(a, 'acc-imp-' + i)).filter(Boolean).forEach(a => map.set(a.id, a));
      if (map.size > 0) nextAccounts = [...map.values()];
    }
    if (json.budgets !== undefined) {
      if (!json.budgets || Array.isArray(json.budgets) || typeof json.budgets !== 'object' || Object.values(json.budgets).some(v => !Number.isFinite(Number(v)) || !(Number(v) > 0))) throw new Error('Budget မမှန်ပါ');
      nextBudgets = { ...budgets, ...json.budgets };
    }
    if (json.debts !== undefined) {
      if (!Array.isArray(json.debts)) throw new Error('အကြွေးစာရင်း မမှန်ပါ');
      const imported = json.debts.map(normalizeDebt); if (imported.some(d => !d)) throw new Error('အကြွေးဆပ်မှု မှတ်တမ်း မမှန်ပါ');
      const map = new Map(debts.map(d => [d.id, d]));
      imported.forEach(d => {
        const old = map.get(d.id);
        if (!old) { map.set(d.id, d); return; }
        const payments = [...new Map([...d.payments, ...old.payments].map(p => [p.id, p])).values()].sort((a, b) => a.createdAt - b.createdAt);
        const merged = normalizeDebt({ ...old, legacyPaid: Math.max(old.legacyPaid, d.legacyPaid), payments });
        if (merged) map.set(d.id, merged);
      });
      nextDebts = [...map.values()];
    }
    if (Array.isArray(json.goals)) {
      const map = new Map(goals.map(g => [g.id, g]));
      json.goals.map(normalizeGoal).filter(Boolean).forEach(g => map.set(g.id, g));
      nextGoals = [...map.values()];
    }
    if (!confirm(`စာရင်း ${items.filter(t => !t.deleted).length} ခု၊ ပြေစာဓာတ်ပုံနှင့် ဆက်တင်များကို ပေါင်းထည့်မည်။ လက်ရှိစာရင်း မဖျက်ပါ။ ဆက်လုပ်မလား။`)) return;
    const nextRecords = mergeTx(records, items);
    const entries = [[ACCKEY, nextAccounts], [KEY, nextRecords], [BUDKEY, nextBudgets], [DEBTKEY, nextDebts], [GOALKEY, nextGoals]];
    if (json.preferences && AUTO_LOCK_VALUES.includes(json.preferences.autoLockMs)) entries.push([LOCKKEY, json.preferences.autoLockMs]);
    if (json.preferences?.rates && typeof json.preferences.rates === 'object' && !Array.isArray(json.preferences.rates) && Object.values(json.preferences.rates).every(rate => Number.isFinite(Number(rate)) && Number(rate) > 0)) entries.push([RATEKEY, json.preferences.rates]);
    commitBundleSync(entries);
    accounts = nextAccounts; records = nextRecords; budgets = nextBudgets; debts = nextDebts; goals = nextGoals;
    recordAudit('RESTORE', 'system', `Backup ဖိုင်မှ စာရင်း ${items.filter(t => !t.deleted).length} ခု ပြန်ထည့်သည်`);
    $('autoLock').value = String(autoLockMs()); scheduleAutoLock(); resetForm();
    refresh(); toast('Restore ပြီးပါပြီ');
  } catch (err) { alert('Backup ပြန်ထည့်၍မရပါ: ' + err.message); }
  finally { e.target.value = ''; $('restorePassword').value = ''; }
};

async function hashPin(pin) {
  const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(pin));
  return [...new Uint8Array(buf)].map(x => x.toString(16).padStart(2, '0')).join('');
}
function lock() {
  if (!loadData(PINKEY, null)) return;
  document.querySelectorAll('dialog[open]').forEach(dialog => dialog.close());
  $('lockScreen').classList.remove('hidden'); $('mainApp').inert = true; clearTimeout(idleTimer);
  $('bioUnlock').classList.toggle('hidden', !loadData(BIOKEY, null));
}
function unlock() { $('lockScreen').classList.add('hidden'); $('mainApp').inert = false; $('unlockPin').value = ''; $('lockError').textContent = ''; scheduleAutoLock(); }
$('unlockBtn').onclick = async () => {
  if (await hashPin($('unlockPin').value) === loadData(PINKEY, null)) unlock();
  else { $('lockError').textContent = 'PIN မှားနေပါသည်'; $('unlockPin').value = ''; }
};
$('unlockPin').onkeydown = e => { if (e.key === 'Enter') $('unlockBtn').click(); };
let hiddenAt = 0, idleTimer;
function autoLockMs() {
  const value = loadData(LOCKKEY, 60000); return AUTO_LOCK_VALUES.includes(value) ? value : 60000;
}
function scheduleAutoLock() {
  clearTimeout(idleTimer);
  if (document.hidden || hiddenAt || !loadData(PINKEY, null) || !$('lockScreen').classList.contains('hidden')) return;
  const delay = autoLockMs();
  if (delay > 0) idleTimer = setTimeout(lock, delay);
}
function appVisibility(active) {
  if (!active) {
    if (!hiddenAt) hiddenAt = Date.now(); clearTimeout(idleTimer);
    if (autoLockMs() === 0) lock();
  } else {
    if (hiddenAt && Date.now() - hiddenAt >= autoLockMs()) lock();
    hiddenAt = 0; scheduleAutoLock();
  }
}
document.addEventListener('visibilitychange', () => appVisibility(!document.hidden));
['pointerdown', 'keydown', 'input', 'touchstart', 'scroll'].forEach(event => document.addEventListener(event, scheduleAutoLock, { passive: true }));
$('languageSelect').value = getLanguage();
applyTranslations(document.body, getLanguage());
$('languageSelect').onchange = () => {
  setLanguage($('languageSelect').value);
  saveData(LANGKEY, getLanguage());
  applyTranslations(document.body, getLanguage());
  refresh();
  applyTranslations(document.body, getLanguage());
};
$('autoLock').value = String(autoLockMs());
$('autoLock').onchange = () => {
  if (saveData(LOCKKEY, Number($('autoLock').value))) { scheduleAutoLock(); toast('Auto-Lock အချိန် သိမ်းပြီးပါပြီ'); }
  else $('autoLock').value = String(autoLockMs());
};
if (isNative()) {
  try {
    Promise.resolve(getNativePlugin('App').addListener('appStateChange', state => appVisibility(state.isActive))).catch(err => console.warn('Native lifecycle listener unavailable', err));
  } catch (err) { console.warn('Native lifecycle listener unavailable; using visibility events', err); }
}
$('setPinBtn').onclick = async () => {
  const p = $('newPin').value;
  if (!/^\d{4,8}$/.test(p) || p !== $('confirmPin').value) return alert('PIN ကို ဂဏန်း ၄–၈ လုံး၊ နှစ်ကြိမ်တူအောင် ထည့်ပါ');
  saveData(PINKEY, await hashPin(p));
  recordAudit('SECURITY', 'system', 'PIN Lock သတ်မှတ်သည်');
  $('newPin').value = $('confirmPin').value = ''; scheduleAutoLock(); renderAuditHistory(); toast('PIN သတ်မှတ်ပြီးပါပြီ');
};
$('removePinBtn').onclick = () => {
  if (!confirm('PIN Lock ပိတ်မလား။')) return;
  removeItemSync(PINKEY); removeItemSync(BIOKEY); clearTimeout(idleTimer); unlock();
  recordAudit('SECURITY', 'system', 'PIN Lock ပိတ်လိုက်သည်');
  renderAuditHistory(); toast('PIN ပိတ်ပြီးပါပြီ');
};
$('bioSetupBtn').onclick = async () => {
  if (!loadData(PINKEY, null)) return alert('PIN ကို အရင်သတ်မှတ်ပါ');
  if (!window.PublicKeyCredential) return alert('ဤဖုန်း/Browser တွင် မရနိုင်ပါ');
  try {
    const cred = await navigator.credentials.create({ publicKey: {
      challenge: crypto.getRandomValues(new Uint8Array(32)), rp: { name: 'Shwe Wallet အသုံးစာရင်း' },
      user: { id: crypto.getRandomValues(new Uint8Array(16)), name: 'local-user', displayName: 'Shwe Wallet User' },
      pubKeyCredParams: [{ type: 'public-key', alg: -7 }, { type: 'public-key', alg: -257 }],
      authenticatorSelection: { authenticatorAttachment: 'platform', userVerification: 'required' }, timeout: 60000 } });
    saveData(BIOKEY, btoa(String.fromCharCode(...new Uint8Array(cred.rawId))));
    toast('Biometric ထည့်ပြီးပါပြီ');
  } catch (e) { alert('မအောင်မြင်ပါ: ' + e.message); }
};
$('bioUnlock').onclick = async () => {
  try {
    const bioRaw = loadData(BIOKEY, '');
    const id = Uint8Array.from(atob(bioRaw), c => c.charCodeAt(0));
    if (await navigator.credentials.get({ publicKey: { challenge: crypto.getRandomValues(new Uint8Array(32)), allowCredentials: [{ type: 'public-key', id }], userVerification: 'required', timeout: 60000 } })) unlock();
  } catch { $('lockError').textContent = 'မအောင်မြင်ပါ။ PIN ဖြင့်ဖွင့်ပါ။'; }
};


const THEME_KEY = 'shweWalletTheme';
const FONT_SCALE_KEY = 'shweWalletFontScale';

function applyTheme(theme) {
  const t = ['dark', 'reading'].includes(theme) ? theme : 'light';
  document.documentElement.setAttribute('data-theme', t);
  const metaTheme = document.querySelector('meta[name="theme-color"]');
  if (metaTheme) metaTheme.setAttribute('content', t === 'dark' ? '#060d1f' : (t === 'reading' ? '#3b2a1a' : '#081644'));
  document.querySelectorAll('#themeSelector .choice-btn').forEach(btn => {
    btn.classList.toggle('active', btn.dataset.themeVal === t);
  });
  try { localStorage.setItem(THEME_KEY, t); } catch {}
}

function applyFontScale(scale) {
  const valid = ['0.9', '1', '1.15'];
  const s = valid.includes(String(scale)) ? String(scale) : '1';
  document.documentElement.style.setProperty('--font-scale', s);
  document.querySelectorAll('#fontSizeSelector .choice-btn').forEach(btn => {
    btn.classList.toggle('active', btn.dataset.fontVal === s);
  });
  try { localStorage.setItem(FONT_SCALE_KEY, s); } catch {}
}

document.querySelectorAll('#themeSelector .choice-btn').forEach(btn => {
  btn.onclick = () => {
    applyTheme(btn.dataset.themeVal);
    toast('မြင်ကွင်းပုံစံ ပြောင်းပြီးပါပြီ');
  };
});

document.querySelectorAll('#fontSizeSelector .choice-btn').forEach(btn => {
  btn.onclick = () => {
    applyFontScale(btn.dataset.fontVal);
    toast('စာလုံးအရွယ်အစား ပြောင်းပြီးပါပြီ');
  };
});

try {
  applyTheme(localStorage.getItem(THEME_KEY) || 'light');
  applyFontScale(localStorage.getItem(FONT_SCALE_KEY) || '1');
} catch {
  applyTheme('light');
  applyFontScale('1');
}

async function boot() {
  const storageInfo = await initStorage(ALL_KEYS);
  const savedAccs = (loadData(ACCKEY, null) || []).map((a, i) => normalizeAccount(a, 'acc-' + i)).filter(Boolean);
  records = (loadData(KEY, []) || []).map((t, i) => normalizeTx(t, 'old-' + i)).filter(Boolean);
  let loadedAccs = savedAccs.length ? savedAccs : [...DEFAULT_WALLET];
  if (loadedAccs.length > 1) {
    const hasShweTx = records.some(t => !t.deleted && t.accountId === DEFAULT_ACCOUNT_ID);
    if (!hasShweTx) {
      loadedAccs = loadedAccs.filter(a => !(a.id === DEFAULT_ACCOUNT_ID && a.name === 'Shwe Wallet' && Number(a.initBalance) === 0));
    }
  }
  accounts = loadedAccs.length ? loadedAccs : [...DEFAULT_WALLET];
  budgets = loadData(BUDKEY, {}) || {};
  debts = (loadData(DEBTKEY, []) || []).map(normalizeDebt).filter(Boolean);
  goals = (loadData(GOALKEY, []) || []).map(normalizeGoal).filter(Boolean);
  auditLog = Array.isArray(loadData(AUDITKEY, [])) ? loadData(AUDITKEY, []) : [];

  if (storageInfo.migratedCount > 0) {
    recordAudit('MIGRATE', 'system', `localStorage မှ IndexedDB သို့ ဒေတာ ${storageInfo.migratedCount} မျိုး ပြောင်းရွှေ့ပြီးသည်`);
  }

  let installEvent;
  addEventListener('beforeinstallprompt', e => { e.preventDefault(); installEvent = e; $('installBtn').classList.remove('hidden'); });
  $('installBtn').onclick = async () => { await installEvent.prompt(); $('installBtn').classList.add('hidden'); };

  $('periodDate').value = today();
  $('reportDate').value = today();
  $('debtDue').value = today();
  $('autoLock').value = String(autoLockMs());

  lock();
  resetForm();
  refresh();
  showLastBackup();
  applyTranslations(document.body, getLanguage());
  try { localStorage.removeItem('financePro2FirebaseConfig'); localStorage.removeItem('financePro2Owner'); } catch {}
  if ('serviceWorker' in navigator && !isNative()) navigator.serviceWorker.register('./sw.js').catch(() => {});
}

boot();
