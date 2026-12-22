// Simpan halaman game supaya bisa dibuka tanpa internet. Online: selalu ambil versi terbaru.
const CACHE = 'smash-club-v1';
self.addEventListener('install', e => e.waitUntil(caches.open(CACHE).then(c => c.add('./')).then(() => self.skipWaiting())));
self.addEventListener('activate', e => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', e => {
  if (e.request.mode !== 'navigate') return;
  e.respondWith(fetch(e.request).then(r => {
    if (r.ok && (r.headers.get('content-type') || '').includes('text/html')) {
      const copy = r.clone();
      e.waitUntil(caches.open(CACHE).then(c => c.put('./', copy)));
      return r;
    }
    return caches.match('./').then(c => c || r);
  }).catch(() => caches.match('./')));
});
