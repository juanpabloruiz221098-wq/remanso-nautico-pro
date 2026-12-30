// Remanso PRO v4.1 Service Worker - Offline-Ready PWA
const CACHE_NAME = 'remanso-cache-v5';
const PRECACHE_ASSETS = [
  '/',
  '/manifest.json',
  '/icon-192.svg',
  '/icon-512.svg',
  '/vendor/tailwind.css',
  '/vendor/chart.min.js',
  '/vendor/lucide.min.js',
  '/vendor/leaflet.css',
  '/vendor/leaflet.js'
];

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(CACHE_NAME).then((cache) => {
      return Promise.allSettled(
        PRECACHE_ASSETS.map((url) => cache.add(url).catch(() => null))
      );
    })
  );
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((keys) =>
      Promise.all(
        keys.map((key) => (key !== CACHE_NAME ? caches.delete(key) : Promise.resolve()))
      )
    )
  );
  self.clients.claim();
});

self.addEventListener('fetch', (event) => {
  const { request } = event;
  const url = new URL(request.url);

  if (request.method !== 'GET' || url.protocol.startsWith('ws')) {
    return;
  }

  // Solo cachear peticiones del mismo origen (dejar Open-Meteo/INA/tiles ir directo a red)
  if (url.origin !== self.location.origin) {
    return;
  }

  // No interceptar descarga del APK binario
  if (url.pathname.startsWith('/download/') || url.pathname.endsWith('.apk')) {
    return;
  }

  // Network-First para HTML principal, health y rutas de API (siempre al día tras deploy, con fallback offline)
  if (
    request.mode === 'navigate' ||
    url.pathname === '/' ||
    url.pathname === '/health' ||
    url.pathname.startsWith('/api/')
  ) {
    event.respondWith(
      fetch(request)
        .then((response) => {
          if (response && response.ok && url.pathname !== '/health') {
            const clone = response.clone();
            caches.open(CACHE_NAME).then((cache) => cache.put(request, clone));
          }
          return response;
        })
        .catch(() => caches.match(request).then((cached) => cached || caches.match('/')))
    );
    return;
  }

  // Cache-First con actualización silenciosa para /vendor/* y /static/*
  event.respondWith(
    caches.match(request).then((cachedResponse) => {
      if (cachedResponse) return cachedResponse;
      return fetch(request).then((networkResponse) => {
        if (networkResponse && networkResponse.ok) {
          const clone = networkResponse.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(request, clone));
        }
        return networkResponse;
      });
    })
  );
});
