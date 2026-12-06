// The viewport follows one illustrative table history. Revisions increase in whole steps.
(() => {
  const hero = document.querySelector('.hero');
  const button = hero.querySelector('.motion-toggle');
  const preference = matchMedia('(prefers-reduced-motion: reduce)');
  const series = [...hero.querySelectorAll('.wm-series')].map(group => {
    const path = group.querySelector('.history');
    const steps = [...path.getAttribute('d').matchAll(/H(\d+)V(\d+)/g)]
      .map(([, x, y]) => ({ x: Number(x), y: Number(y) }));
    return { group, path, steps, tip: group.querySelector('circle') };
  });
  const start = 20;
  const end = 304;
  const windowWidth = end - start;
  const revisionHeight = 16;
  const revisionsPerCycle = 8;
  let offset = 0;
  let paused = preference.matches;
  let visible = true;
  let frame;
  let lastTime;

  function draw() {
    const firstCycle = Math.floor(offset / windowWidth);
    const localOffset = offset % windowWidth;
    const verticalShift = localOffset / windowWidth * revisionsPerCycle * revisionHeight;
    for (const trace of series) {
      const lastStep = trace.steps[trace.steps.length - 1];
      let y = firstCycle === 0 ? 160 : lastStep.y + revisionsPerCycle * revisionHeight;
      let line = '';
      for (let cycle = 0; cycle <= 1; cycle++) {
        for (const step of trace.steps) {
          const x = step.x + cycle * windowWidth - localOffset;
          if (x > end) break;
          if (x > start) {
            if (!line) line = 'M' + start + ' ' + (y + verticalShift);
            line += 'H' + x.toFixed(2) + 'V' + (step.y - cycle * revisionsPerCycle * revisionHeight + verticalShift).toFixed(2);
          }
          y = step.y - cycle * revisionsPerCycle * revisionHeight;
        }
      }
      trace.path.setAttribute('d', line + 'H' + end);
      trace.tip.setAttribute('cy', (y + verticalShift).toFixed(2));
    }
  }

  function animate(now) {
    if (lastTime !== undefined && now - lastTime < 32) {
      frame = requestAnimationFrame(animate);
      return;
    }
    if (lastTime !== undefined) offset += Math.min(now - lastTime, 100) * .013;
    lastTime = now;
    draw();
    frame = requestAnimationFrame(animate);
  }

  function refresh() {
    cancelAnimationFrame(frame);
    lastTime = undefined;
    button.textContent = paused ? '▷' : 'Ⅱ';
    button.setAttribute('aria-label', paused ? 'Resume background animation' : 'Pause background animation');
    if (!paused && visible && !document.hidden) frame = requestAnimationFrame(animate);
  }

  button.addEventListener('click', () => { paused = !paused; refresh(); });
  preference.addEventListener('change', event => {
    paused = event.matches;
    draw();
    refresh();
  });
  document.addEventListener('visibilitychange', refresh);
  new IntersectionObserver(([entry]) => { visible = entry.isIntersecting; refresh(); }).observe(hero);
  draw();
  refresh();
})();
