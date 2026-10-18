const admin = db.getSiblingDB('admin');

// One custom role per layer, scoped to that database only.
const layers = [
  { db: 'bronze', role: 'bronze_append',  actions: ['find', 'insert'] },
  { db: 'dlq',    role: 'dlq_append',     actions: ['find', 'insert'] },
  { db: 'gold',   role: 'gold_readwrite', actions: ['find', 'insert', 'update', 'remove'] },
];

layers.forEach(({ db: name, role, actions }) => {
  admin.createRole({
    role,
    privileges: [{ resource: { db: name, collection: '' }, actions }],
    roles: [],
  });
});

admin.createUser({
  user: process.env.MONGO_PIPELINE_USERNAME,
  pwd: process.env.MONGO_PIPELINE_PASSWORD,
  roles: layers.map(l => ({ role: l.role, db: 'admin' })),
});