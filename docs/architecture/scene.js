// The 3D view: three machines, and what moves between them. Everything on
// screen follows from the scenario and the time, so any moment can be drawn.
/* global THREE */

const COLORS = {
  ground: 0x0c1120, slab: 0x1e2740, slabEdge: 0x3a4870, gateway: 0x3565ea, record: 0x2b3656,
  request: 0x6f9bff, protected: 0xc194ff, ok: 0x45cf97, bad: 0xff7583, web: 0x5f7fd0, tool: 0x3f9f8f, dark: 0x171d2e,
};
const MACHINES = { a: [-6.6, 0, 2.6], b: [0, 0, -5.2], c: [6.6, 0, 2.6] };
const LOCAL = { gateway: [0, 0, 0.9], record: [-2.1, 0, 0.9], left: [1.15, 0, -1.2], right: [2.45, 0, -1.2], agent: [-1.5, 0, -1.3] };
const PLATE = 0.16;
const SAVED_BEFORE = 4;

// Names of points: "a.gateway" is on machine a, "client" stands before it.
const at = (machine, part, y) => {
  const [mx, , mz] = MACHINES[machine];
  const [x, , z] = LOCAL[part];
  return new THREE.Vector3(mx + x, y, mz + z);
};
const HEIGHT = { gateway: 1.7, record: 1.5, left: 1.35, right: 1.35, agent: 1.5 };
function point(name) {
  if (name === 'client') return new THREE.Vector3(-6.6, 1.0, 8.3);
  const [machine, part] = name.split('.');
  return at(machine, part, HEIGHT[part]);
}

// hop: a message from one point to the next. save: an entry in every record.
const hop = (t, from, to, kind = 'request', takes = 0.7) => ({ t, end: t + takes, from, to, kind });
const save = (t, owner = 'a') => [
  ...(owner === 'a' ? [hop(t, 'a.gateway', 'a.record', 'protected', 0.4)] : [hop(t, `${owner}.gateway`, 'a.record', 'protected', 0.6)]),
  hop(t + 0.5, 'a.record', 'b.record', 'protected', 0.6),
  hop(t + 0.5, 'a.record', 'c.record', 'protected', 0.6),
  { t: t + 1.0, saved: true },
];

const SCENARIOS = {
  request: {
    length: 9,
    hops: [0, 4.5].flatMap((s, i) => {
      const m = i ? 'c' : 'b';
      const part = i ? 'right' : 'left';
      return [
        hop(s + 0.3, 'client', 'a.gateway'), hop(s + 1.0, 'a.gateway', `${m}.gateway`, 'request', 0.9), hop(s + 1.9, `${m}.gateway`, `${m}.${part}`, 'request', 0.5),
        hop(s + 2.5, `${m}.${part}`, `${m}.gateway`, 'ok', 0.5), hop(s + 3.0, `${m}.gateway`, 'a.gateway', 'ok', 0.8), hop(s + 3.8, 'a.gateway', 'client', 'ok', 0.6),
      ];
    }),
    text: [[0, 'Your app calls one local address. The gateway on its machine finds a healthy copy, wherever it runs.'], [4.5, 'The next request can go to another machine. Your app does not notice.']],
  },
  protected: {
    length: 13,
    hops: [
      hop(0.3, 'client', 'a.gateway', 'protected'), ...save(1.1), hop(2.4, 'a.gateway', 'c.gateway', 'protected', 0.9), hop(3.3, 'c.gateway', 'c.right', 'protected', 0.5),
      hop(3.9, 'c.right', 'c.gateway', 'ok', 0.5), hop(4.4, 'c.gateway', 'a.gateway', 'ok', 0.9), ...save(5.4), hop(6.8, 'a.gateway', 'client', 'ok', 0.7),
      hop(9.0, 'client', 'a.gateway', 'protected'), hop(9.7, 'a.gateway', 'a.record', 'protected', 0.5), hop(10.3, 'a.record', 'a.gateway', 'ok', 0.5), hop(10.8, 'a.gateway', 'client', 'ok', 0.7),
    ],
    text: [[0, 'A request with a key is written down on most machines before it is sent.'], [3.9, 'Its answer is saved the same way.'], [8.6, 'The same request again gets the saved answer. The service is not called twice.']],
  },
  failure: {
    length: 14,
    down: { b: [3, 11] },
    hops: [
      hop(0.3, 'client', 'a.gateway'), hop(1.0, 'a.gateway', 'b.gateway', 'request', 0.8), hop(1.8, 'b.gateway', 'b.left', 'request', 0.4), hop(2.2, 'b.left', 'b.gateway', 'ok', 0.4),
      hop(3.4, 'client', 'a.gateway'), hop(4.1, 'a.gateway', 'b.gateway', 'bad', 0.7),
      hop(4.9, 'a.gateway', 'a.left', 'request', 0.6), hop(5.6, 'a.left', 'a.gateway', 'ok', 0.5), hop(6.1, 'a.gateway', 'client', 'ok', 0.6),
      ...[7, 8.6].flatMap((s) => [hop(s, 'client', 'a.gateway', 'request', 0.5), hop(s + 0.5, 'a.gateway', 'a.left', 'request', 0.4), hop(s + 0.9, 'a.left', 'a.gateway', 'ok', 0.3), hop(s + 1.2, 'a.gateway', 'client', 'ok', 0.4)]),
      hop(11.6, 'a.record', 'b.record', 'protected', 0.8),
    ],
    text: [[0, 'Three machines share the work.'], [3, 'One dies. A read that hits it is tried once more on another copy.'], [6.8, 'The others notice within seconds and stop sending work there.'], [11, 'When it returns, it catches up on what it missed.']],
  },
  agent: {
    length: 23,
    down: { b: [9.6, 23] },
    agent: (t) => (t < 9.6 ? 'b' : t < 12.5 ? null : 'c'),
    hops: [
      ...[['b.right', 0.3], ['a.left', 3.4], ['c.right', 6.5]].flatMap(([tool, s]) => [
        hop(s, 'b.agent', 'b.gateway', 'protected', 0.4), hop(s + 0.4, 'b.gateway', tool, 'protected', 0.8), hop(s + 1.2, tool, 'b.gateway', 'ok', 0.6), ...save(s + 1.8, 'b'),
      ]),
      hop(12.8, 'c.agent', 'c.gateway', 'protected', 0.4), hop(13.3, 'c.gateway', 'c.record', 'protected', 0.4),
      ...[0, 1, 2].flatMap((i) => [hop(14 + i * 0.6, 'c.record', 'c.agent', 'ok', 0.5)]),
      hop(16.6, 'c.agent', 'c.gateway', 'protected', 0.4), hop(17, 'c.gateway', 'a.left', 'protected', 0.8), hop(17.8, 'a.left', 'c.gateway', 'ok', 0.6),
      hop(18.4, 'c.gateway', 'a.record', 'protected', 0.6), hop(19, 'a.record', 'c.record', 'protected', 0.6), { t: 19.6, saved: true },
      hop(20.2, 'c.gateway', 'c.agent', 'ok', 0.5),
    ],
    text: [[0, 'An AI agent works step by step. Every finished step is saved on most machines.'], [9.6, 'Its machine dies in the middle of the work.'], [12.5, 'Another copy of the agent takes over and gets the finished steps back.'], [16.4, 'It continues with the next step. Nothing finished is done again.']],
  },
};

function lerpColor(mesh, hex, amount) {
  mesh.material.color.setHex(mesh.userData.color).lerp(new THREE.Color(hex), amount);
}

/** Builds the scene on a canvas. draw(name, t, camera) shows one moment. */
function createScene(canvas, labels) {
  const renderer = new THREE.WebGLRenderer({ canvas, antialias: true });
  renderer.shadowMap.enabled = true;
  renderer.shadowMap.type = THREE.PCFSoftShadowMap;
  const scene = new THREE.Scene();
  scene.background = new THREE.Color(COLORS.ground);
  scene.fog = new THREE.Fog(COLORS.ground, 34, 62);
  const camera = new THREE.PerspectiveCamera(32, 1, 0.1, 120);
  scene.add(new THREE.HemisphereLight(0xc7d6ff, 0x10162a, 1.6));
  const sun = new THREE.DirectionalLight(0xffffff, 2.4);
  sun.position.set(-9, 18, 10);
  sun.castShadow = true;
  sun.shadow.mapSize.set(2048, 2048);
  Object.assign(sun.shadow.camera, { left: -16, right: 16, top: 16, bottom: -16 });
  scene.add(sun);

  const add = (geometry, color, [x, y, z], options = {}) => {
    const mesh = new THREE.Mesh(geometry, new THREE.MeshStandardMaterial({ color, roughness: 0.55, metalness: 0.1, ...options }));
    mesh.position.set(x, y, z);
    mesh.userData.color = color;
    mesh.castShadow = true;
    mesh.receiveShadow = true;
    scene.add(mesh);
    return mesh;
  };
  // Only shadows fall on the ground, so it has the color of the page.
  const ground = new THREE.Mesh(new THREE.PlaneGeometry(200, 200), new THREE.ShadowMaterial({ opacity: 0.5 }));
  ground.position.y = -0.45;
  ground.rotation.x = -Math.PI / 2;
  ground.receiveShadow = true;
  scene.add(ground);

  const machines = {};
  for (const name of Object.keys(MACHINES)) {
    const [x, , z] = MACHINES[name];
    const slab = add(new THREE.BoxGeometry(6.8, 0.4, 5), COLORS.slab, [x, 0, z]);
    const edge = new THREE.LineSegments(new THREE.EdgesGeometry(slab.geometry), new THREE.LineBasicMaterial({ color: COLORS.slabEdge }));
    slab.add(edge);
    const part = (key, geometry, color, y) => add(geometry, color, at(name, key, y).toArray());
    const gateway = part('gateway', new THREE.CylinderGeometry(0.62, 0.74, 1.3, 6), COLORS.gateway, 0.85);
    const left = part('left', new THREE.BoxGeometry(0.95, 0.95, 0.95), COLORS.web, 0.68);
    const right = part('right', new THREE.BoxGeometry(0.95, 0.95, 0.95), COLORS.tool, 0.68);
    const agent = part('agent', new THREE.IcosahedronGeometry(0.62, 1), COLORS.protected, 0.95);
    const plates = Array.from({ length: SAVED_BEFORE + 6 }, (_, i) =>
      add(new THREE.CylinderGeometry(0.66, 0.66, PLATE * 0.72, 32), COLORS.record, at(name, 'record', 0.28 + i * PLATE).toArray()));
    machines[name] = { slab, edge, plates, agent, parts: [gateway, left, right] };
  }
  add(new THREE.BoxGeometry(2.6, 0.22, 1.5), COLORS.slab, [-6.6, 0, 8.3]);
  add(new THREE.BoxGeometry(2.0, 0.05, 1.0), COLORS.request, [-6.6, 0.14, 8.3], { emissive: COLORS.request, emissiveIntensity: 0.35 });

  // The lines between the gateways.
  const arc = (from, to) => {
    const [p, q] = [point(from), point(to)];
    const middle = p.clone().add(q).multiplyScalar(0.5);
    middle.y += from[0] === to[0] && from !== 'client' ? 0.5 : 1.7;
    return new THREE.QuadraticBezierCurve3(p, middle, q);
  };
  for (const [from, to] of [['a.gateway', 'b.gateway'], ['b.gateway', 'c.gateway'], ['a.gateway', 'c.gateway']]) {
    const line = new THREE.Mesh(new THREE.TubeGeometry(arc(from, to), 48, 0.03, 6), new THREE.MeshBasicMaterial({ color: 0x44537f }));
    scene.add(line);
  }

  // Messages are taken from a pool: a ball and its trail.
  const TRAIL = 9;
  const pool = Array.from({ length: 4 }, () => Array.from({ length: TRAIL }, (_, i) => {
    const ball = new THREE.Mesh(new THREE.SphereGeometry(0.23 * (1 - i / (TRAIL + 2)), 14, 10), new THREE.MeshBasicMaterial({ transparent: true, opacity: 1 - i / TRAIL }));
    scene.add(ball);
    return ball;
  }));

  const isDown = (s, name, t) => s.down?.[name] && t >= s.down[name][0] && t < s.down[name][1];
  const fall = (s, name, t) => {
    if (!s.down?.[name]) return 0;
    const [from, to] = s.down[name];
    return Math.min(1, Math.max(0, (t - from) / 0.5)) * (to >= s.length ? 1 : 1 - Math.min(1, Math.max(0, (t - to) / 0.8)));
  };

  function draw(name, t, view) {
    const s = SCENARIOS[name];
    const saves = s.hops.filter((h) => h.saved);
    for (const [key, m] of Object.entries(machines)) {
      const dead = fall(s, key, t);
      lerpColor(m.slab, COLORS.dark, dead);
      m.edge.material.color.setHex(COLORS.slabEdge).lerp(new THREE.Color(COLORS.bad), dead);
      for (const part of m.parts) lerpColor(part, COLORS.dark, dead);
      const owner = s.agent?.(t) === key;
      m.agent.visible = Boolean(s.agent) && key !== 'a';
      lerpColor(m.agent, dead ? COLORS.dark : 0x4a4468, owner ? 0 : 1);
      m.agent.material.emissive.setHex(COLORS.protected);
      m.agent.material.emissiveIntensity = owner ? 0.35 + 0.15 * Math.sin(t * 5) : 0;
      m.agent.rotation.y = owner ? t : 0;
      m.plates.forEach((plate, i) => {
        const entry = saves[i - SAVED_BEFORE];
        let seen = i < SAVED_BEFORE ? 99 : entry ? t - entry.t : -1;
        if (entry && isDown(s, key, entry.t)) seen = -1;
        plate.visible = seen >= 0;
        lerpColor(plate, dead ? COLORS.dark : COLORS.protected, dead || (i < SAVED_BEFORE ? 0 : Math.max(0.55, 1 - seen / 3)));
      });
    }
    const moving = s.hops.filter((h) => !h.saved && t >= h.t && t < h.end + 0.15);
    pool.forEach((balls, i) => {
      const h = moving[i];
      balls.forEach((ball, k) => {
        const u = h ? (t - h.t) / (h.end - h.t) - k * 0.035 : -1;
        ball.visible = u >= 0 && u <= 1;
        if (!ball.visible) return;
        ball.position.copy(arc(h.from, h.to).getPoint(u * u * (3 - 2 * u)));
        ball.material.color.setHex(COLORS[h.kind]);
      });
    });

    const { width, height } = view;
    renderer.setPixelRatio(view.ratio ?? 1);
    renderer.setSize(width, height, false);
    camera.aspect = width / height;
    // Narrow screens stand further back, so that all machines fit.
    const distance = (view.distance ?? 26) * Math.max(1, 1.7 / camera.aspect);
    camera.position.set(Math.sin(view.turn) * Math.cos(view.tilt) * distance, Math.sin(view.tilt) * distance, Math.cos(view.turn) * Math.cos(view.tilt) * distance);
    camera.lookAt(0, 0.4, 0.9);
    camera.updateProjectionMatrix();
    camera.updateMatrixWorld();
    scene.fog.near = distance + 6;
    scene.fog.far = distance + 34;
    renderer.render(scene, camera);

    for (const label of labels) {
      const p = label.name === 'client' ? new THREE.Vector3(-6.6, 0.2, 9.5) : labelPoint(label.name);
      p.project(camera);
      const agent = label.name.endsWith('.agent');
      label.element.hidden = agent && !(s.agent && s.agent(t) === label.name[0]);
      label.element.style.transform = `translate(${((p.x + 1) / 2) * width}px, ${((1 - p.y) / 2) * height}px) translate(-50%, -50%)`;
      const machine = label.name.length === 1 && label.name;
      if (machine) {
        label.element.classList.toggle('down', Boolean(isDown(s, machine, t)));
        label.element.textContent = isDown(s, machine, t) ? `Machine ${machine.toUpperCase()} is down` : `Machine ${machine.toUpperCase()}`;
      }
    }
    return s.text.findLast(([from]) => t >= from)[1];
  }
  const labelPoint = (name) => {
    if (name.length === 1) return new THREE.Vector3(MACHINES[name][0], 0.1, MACHINES[name][2] + 3.05);
    const [machine, part] = name.split('.');
    return at(machine, part, { gateway: 2.1, record: 2.35, left: 1.75, right: 1.75, agent: 2.1 }[part]);
  };
  return { draw };
}
