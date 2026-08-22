var CACHE_NAME = 'nohayp2p-cache-v5';
var CACHE_PREFIX = 'nohayp2p-cache-';
var urlsToCache = [
  'index.html',
  './',
  'manifest.json',
  'styles.css',
  'scripts/network.js',
  'scripts/ui.js',
  'scripts/clipboard.js',
  'sounds/blop.mp3',
  'images/favicon-96x96.png',
  'images/apple-touch-icon.png',
  'images/android-chrome-192x192.png',
  'images/android-chrome-512x512.png'
];

self.addEventListener('install', function(event) {
  // Perform install steps
  event.waitUntil(
    caches.open(CACHE_NAME)
      .then(function(cache) {
        console.log('Opened cache');
        return cache.addAll(urlsToCache);
      })
      .then(function() {
        // activate immediately, don't wait for old clients to close
        return self.skipWaiting();
      })
  );
});


self.addEventListener('fetch', function(event) {
  // only GET requests are cacheable; let everything else hit the network
  if (event.request.method !== 'GET') return;
  event.respondWith(
    caches.match(event.request)
      .then(function(response) {
        // Cache hit - return response
        if (response) {
          return response;
        }
        return fetch(event.request);
      }
    )
  );
});


self.addEventListener('activate', function(event) {
  console.log('Updating Service Worker...')
  event.waitUntil(
    caches.keys().then(function(cacheNames) {
      return Promise.all(
        cacheNames.filter(function(cacheName) {
          // remove only outdated versions of *this app's* cache;
          // caches are shared across the whole origin
          return cacheName.indexOf(CACHE_PREFIX) === 0 && cacheName !== CACHE_NAME;
        }).map(function(cacheName) {
          return caches.delete(cacheName);
        })
      );
    }).then(function() {
      // take control of open pages right away
      return self.clients.claim();
    })
  );
});
