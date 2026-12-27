'use strict';

// Default dark store directory (Bengaluru cluster) for nearest-store fulfilment.
const DEFAULT_STORES = [
  { id: 'store-indiranagar', name: 'Indiranagar Dark Store', lat: 12.9784, lng: 77.6408, city: 'Bengaluru' },
  { id: 'store-koramangala', name: 'Koramangala Dark Store', lat: 12.9352, lng: 77.6245, city: 'Bengaluru' },
  { id: 'store-hsr', name: 'HSR Layout Dark Store', lat: 12.9116, lng: 77.6389, city: 'Bengaluru' },
  { id: 'store-whitefield', name: 'Whitefield Dark Store', lat: 12.9698, lng: 77.7500, city: 'Bengaluru' },
  { id: 'store-jayanagar', name: 'Jayanagar Dark Store', lat: 12.9250, lng: 77.5938, city: 'Bengaluru' },
  { id: 'store-mgroad', name: 'MG Road Dark Store', lat: 12.9756, lng: 77.6066, city: 'Bengaluru' },
  { id: 'store-1', name: 'Central Flash Dark Store', lat: 12.9716, lng: 77.5946, city: 'Bengaluru' },
];

function haversineKm(lat1, lng1, lat2, lng2) {
  const R = 6371;
  const toRad = (deg) => (deg * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLng = toRad(lng2 - lng1);
  const a =
    Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLng / 2) ** 2;
  return Number((2 * R * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))).toFixed(3));
}

function rankStoresByDistance(stores, lat, lng) {
  return stores
    .map((store) => ({
      ...store,
      distanceKm: haversineKm(lat, lng, store.lat, store.lng),
    }))
    .sort((a, b) => a.distanceKm - b.distanceKm);
}

module.exports = {
  DEFAULT_STORES,
  haversineKm,
  rankStoresByDistance,
};
