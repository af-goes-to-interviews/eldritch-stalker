const need = name => {
  const v = process.env[name];
  if (!v) throw new Error(`missing env var: ${name}`);
  return v;
};

const admin = db.getSiblingDB('admin');

const layers = [
  { db: 'bronze', role: 'bronze_append',  actions: ['find', 'insert', 'collStats'] },
  { db: 'dlq',    role: 'dlq_append',     actions: ['find', 'insert'] },
  { db: 'gold',   role: 'gold_readwrite', actions: ['find', 'insert', 'update', 'remove'] },
  { db: 'audit',  role: 'audit_append',   actions: ['find', 'insert'] },
];

layers.forEach(({ db: name, role, actions }) => {
  admin.createRole({
    role,
    privileges: [{ resource: { db: name, collection: '' }, actions }],
    roles: [],
  });
});

admin.createUser({
  user: 'pipeline',
  pwd: need('MONGO_PIPELINE_PASSWORD'),
  roles: layers.map(l => ({ role: l.role, db: 'admin' })),
});

admin.createUser({
  user: 'migrator',
  pwd: need('MONGO_MIGRATOR_PASSWORD'),
  roles: layers.flatMap(l => [
    { role: 'dbAdmin',   db: l.db },
    { role: 'readWrite', db: l.db },
  ]),
});
