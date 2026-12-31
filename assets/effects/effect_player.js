/**
 * The World (더월드) - 422 스킬 이펙트 8프레임 스프라이트 플레이어
 * ATLAS_WEBP_V1: 직업별 아틀라스(atlas/<직업>.webp, 672x84 스킬 행) 36장으로 재생해요.
 * 아틀라스가 없으면 낱장 PNG(file)로 폴백해요.
 */
class EffectPlayer {
  constructor(options = {}) {
    this.basePath = options.basePath || './assets/effects/';
    this.configUrl = options.configUrl || './skills_config.json';
    this.byId = new Map();
    this.byName = new Map();
    this.images = new Map();
    this.atlasImages = new Map();
    this.active = [];
    this.ready = false;
  }

  async init() {
    const res = await fetch(this.configUrl);
    if (!res.ok) throw new Error(`skills_config.json 로드 실패: ${res.status}`);
    const list = await res.json();
    for (const item of list) {
      this.byId.set(Number(item.id), item);
      this.byName.set(item.name, item);
    }
    this.ready = true;
    return list.length;
  }

  imageFor(meta) {
    let rec = this.images.get(meta.file);
    if (rec) return rec;
    rec = { img: null, sy: (meta.atlas_row || 0) * 84 };
    this.images.set(meta.file, rec);
    const loadSingle = () => {
      const img = new Image();
      rec.img = img; rec.sy = 0;
      img.src = this.basePath + meta.file.split('/').map(encodeURIComponent).join('/');
    };
    if (!meta.atlas) { loadSingle(); return rec; }
    let img = this.atlasImages.get(meta.job);
    if (!img) {
      img = new Image();
      img.onerror = () => { for (const r of this.images.values()) if (r.img === img && r._fallback) r._fallback(); };
      img.src = this.basePath + meta.atlas.split('/').map(encodeURIComponent).join('/');
      this.atlasImages.set(meta.job, img);
    }
    rec.img = img; rec._fallback = loadSingle;
    return rec;
  }

  preloadJob(jobName) {
    for (const item of this.byId.values()) {
      if (item.job === jobName) this.imageFor(item);
    }
  }

  getSkill(key) {
    if (typeof key === 'number') return this.byId.get(key) || null;
    if (/^\d+$/.test(String(key))) return this.byId.get(Number(key)) || null;
    return this.byName.get(String(key)) || null;
  }

  spawn(key, x, y, opts = {}) {
    const meta = this.getSkill(key);
    if (!meta) {
      console.warn('[EffectPlayer] 존재하지 않는 스킬:', key);
      return null;
    }

    const rec = this.imageFor(meta);
    const img = rec.img;

    const scale = opts.scale ?? meta.scale ?? 1.6;
    const fps = opts.fps ?? meta.fps ?? 12;
    const effect = {
      meta,
      img,
      rec,
      x: x + (opts.offsetX ?? meta.offset_x ?? 0),
      y: y + (opts.offsetY ?? meta.offset_y ?? 0),
      scale,
      frame: 0,
      elapsed: 0,
      frameTime: 1 / fps,
      hitTriggered: false,
      onHit: opts.onHit || null,
      onEnd: opts.onEnd || null,
      blend: opts.blend || meta.blend || 'normal',
    };
    this.active.push(effect);
    return effect;
  }

  update(dt) {
    for (let i = this.active.length - 1; i >= 0; i--) {
      const e = this.active[i];
      if (!e.hitTriggered && e.frame >= e.meta.hit_frame) {
        e.hitTriggered = true;
        if (typeof e.onHit === 'function') e.onHit(e.meta);
      }
      e.elapsed += dt;
      while (e.elapsed >= e.frameTime) {
        e.elapsed -= e.frameTime;
        e.frame++;
        if (e.frame >= e.meta.frames) {
          if (typeof e.onEnd === 'function') e.onEnd(e.meta);
          this.active.splice(i, 1);
          break;
        }
      }
    }
  }

  draw(ctx) {
    if (this.active.length === 0) return;
    ctx.save();
    ctx.imageSmoothingEnabled = false;
    for (const e of this.active) {
      const img = e.rec ? e.rec.img : e.img;
      if (!img || !img.complete || img.naturalWidth === 0) continue;
      const fw = e.meta.frame_width;
      const fh = e.meta.frame_height;
      const dw = fw * e.scale;
      const dh = fh * e.scale;
      ctx.globalCompositeOperation = e.blend === 'lighter' ? 'lighter' : 'source-over';
      ctx.drawImage(
        img,
        e.frame * fw, e.rec ? e.rec.sy : 0, fw, fh,
        e.x - dw / 2, e.y - dh / 2, dw, dh
      );
    }
    ctx.restore();
  }

  clear() {
    this.active.length = 0;
  }
}

if (typeof window !== 'undefined') window.EffectPlayer = EffectPlayer;
if (typeof module !== 'undefined') module.exports = EffectPlayer;
