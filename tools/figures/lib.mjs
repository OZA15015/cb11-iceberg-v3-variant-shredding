// 手書き風の図を SVG で組み立てて PNG にする小さな道具（rough.js + resvg）
import rough from 'roughjs';
import { Resvg } from '@resvg/resvg-js';
import fs from 'node:fs';

export const C = {
  ink: '#1e1e1e', gray: '#868e96', red: '#e03131',
  yellow: '#fcc419', green: '#8ce99a', blue: '#a5d8ff', pyellow: '#fff3bf', pgreen: '#d3f9d8', pblue: '#d0ebff', none: 'none',
};

export class Sketch {
  constructor(w, h, seed = 7, clean = false) {
    this.w = w; this.h = h; this.parts = []; this.clean = clean;
    this.gen = rough.generator();
    this.seed = seed;
  }
  _opts(o = {}) {
    const base = this.clean
      ? { roughness: 0.45, bowing: 0.3, strokeWidth: 2.6, stroke: C.ink, seed: this.seed++, fillStyle: 'solid' }
      : { roughness: 1.1, bowing: 0.8, strokeWidth: 3, stroke: C.ink, seed: this.seed++, fillStyle: 'hachure', hachureGap: 13, fillWeight: 1.3 };
    return { ...base, ...o };
  }
  _draw(d) {
    for (const p of this.gen.toPaths(d)) {
      this.parts.push(`<path d="${p.d}" stroke="${p.stroke}" stroke-width="${p.strokeWidth}" fill="${p.fill || 'none'}" stroke-linecap="round" stroke-linejoin="round"${d.options.strokeLineDash ? ` stroke-dasharray="${d.options.strokeLineDash.join(' ')}"` : ''}/>`);
    }
  }
  rect(x, y, w, h, o = {}) { this._draw(this.gen.rectangle(x, y, w, h, this._opts(o))); }
  line(x1, y1, x2, y2, o = {}) { this._draw(this.gen.line(x1, y1, x2, y2, this._opts(o))); }
  curve(pts, o = {}) { this._draw(this.gen.curve(pts, this._opts(o))); }
  arrow(x1, y1, x2, y2, o = {}) {
    this.line(x1, y1, x2, y2, o);
    const a = Math.atan2(y2 - y1, x2 - x1), L = 22, s = 0.45;
    for (const t of [a + Math.PI - s, a + Math.PI + s]) {
      this.line(x2, y2, x2 + L * Math.cos(t), y2 + L * Math.sin(t), { ...o, strokeLineDash: undefined });
    }
  }
  text(x, y, s, o = {}) {
    const { size = 34, color = C.ink, anchor = 'middle', weight = 'normal' } = o;
    const esc = s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
    this.parts.push(`<text x="${x}" y="${y}" font-family="${this.clean ? 'Noto Sans CJK JP' : 'Excalifont, Xiaolai'}" font-size="${size}" fill="${color}" text-anchor="${anchor}" font-weight="${weight}" dominant-baseline="middle">${esc}</text>`);
  }
  svg() {
    return `<svg xmlns="http://www.w3.org/2000/svg" width="${this.w}" height="${this.h}" viewBox="0 0 ${this.w} ${this.h}"><rect width="100%" height="100%" fill="#ffffff"/>${this.parts.join('')}</svg>`;
  }
  save(png) {
    const r = new Resvg(this.svg(), {
      font: this.clean
        ? { fontFiles: ['/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc', '/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc'], loadSystemFonts: false, defaultFontFamily: 'Noto Sans CJK JP' }
        : { fontFiles: ['fonts/Excalifont.ttf', 'fonts/Xiaolai.ttf'], loadSystemFonts: false, defaultFontFamily: 'Excalifont' },
    });
    fs.writeFileSync(png, r.render().asPng());
  }
}
