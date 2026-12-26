// sample_mflix-inspired realistic MongoDB dataset for RL Probe local testing

db = db.getSiblingDB('rl_sample');

db.movies.insertMany([
  {
    title: "The Great Train Robbery",
    year: 1903,
    runtime: 11,
    genres: ["Short", "Western"],
    cast: ["A.C. Abadie", "Gilbert M. 'Broncho Billy' Anderson"],
    directors: ["Edwin S. Porter"],
    imdb: { rating: 7.4, votes: 9847, id: 439 },
    tomatoes: { viewer: { rating: 3.7, numReviews: 2559 } },
    countries: ["USA"],
    type: "movie",
    released: new Date("1903-12-01T00:00:00Z")
  },
  {
    title: "Metropolis",
    year: 1927,
    runtime: 153,
    genres: ["Drama", "Sci-Fi"],
    cast: ["Alfred Abel", "Gustav Fröhlich", "Rudolf Klein-Rogge"],
    directors: ["Fritz Lang"],
    imdb: { rating: 8.3, votes: 185000, id: 17136 },
    tomatoes: { viewer: { rating: 4.3, numReviews: 45200 } },
    countries: ["Germany"],
    type: "movie",
    released: new Date("1927-01-10T00:00:00Z")
  },
  {
    title: "Spirited Away",
    year: 2001,
    runtime: 125,
    genres: ["Animation", "Adventure", "Family"],
    cast: ["Rumi Hiiragi", "Miyu Irino", "Mari Natsuki"],
    directors: ["Hayao Miyazaki"],
    imdb: { rating: 8.6, votes: 840000, id: 245429 },
    tomatoes: { viewer: { rating: 4.5, numReviews: 340000 } },
    countries: ["Japan"],
    type: "movie",
    released: new Date("2001-07-20T00:00:00Z")
  }
]);

db.users.insertMany([
  { name: "Ned Stark", email: "ned.stark@example.org", preferences: { newsletter: true, theme: "dark" }, createdAt: new Date() },
  { name: "Arya Stark", email: "arya.stark@example.org", preferences: { newsletter: false, theme: "light" }, createdAt: new Date() },
  { name: "Tyrion Lannister", email: "tyrion@example.org", preferences: { newsletter: true, theme: "dark" }, createdAt: new Date() }
]);

db.theaters.insertMany([
  {
    theaterId: 1001,
    location: {
      address: { street1: "340 W Market", city: "Bloomington", state: "MN", zipcode: "55425" },
      geo: { type: "Point", coordinates: [-93.24565, 44.85466] }
    }
  },
  {
    theaterId: 1002,
    location: {
      address: { street1: "7500 Beach Blvd", city: "Buena Park", state: "CA", zipcode: "90620" },
      geo: { type: "Point", coordinates: [-117.9935, 33.8542] }
    }
  }
]);

db.movies.createIndex({ title: 1 });
db.movies.createIndex({ "imdb.rating": -1 });
db.users.createIndex({ email: 1 }, { unique: true });
db.theaters.createIndex({ "location.geo": "2dsphere" });
