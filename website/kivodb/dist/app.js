const navigation = document.querySelector('#navigation');
const menuToggle = document.querySelector('.menu-toggle');
const docsMenu = document.querySelector('.docs-menu');
const dialog = document.querySelector('dialog');
menuToggle.addEventListener('click', () => {
  const open = menuToggle.getAttribute('aria-expanded') !== 'true';
  menuToggle.setAttribute('aria-expanded', String(open));
  navigation.classList.toggle('open', open);
});
document.querySelectorAll('[data-page]').forEach(button => {
  button.addEventListener('click', () => {
    document.querySelector('#dialog-title').textContent = button.dataset.page;
    dialog.showModal();
  });
});
document.querySelectorAll('.dialog-close, .dialog-dismiss').forEach(button => {
  button.addEventListener('click', () => dialog.close());
});
dialog.addEventListener('click', event => {
  if (event.target !== dialog) return;
  const rect = dialog.getBoundingClientRect();
  if (event.clientX < rect.left || event.clientX > rect.right || event.clientY < rect.top || event.clientY > rect.bottom) dialog.close();
});
document.addEventListener('click', event => {
  if (!docsMenu.contains(event.target)) docsMenu.open = false;
});
document.addEventListener('keydown', event => {
  if (event.key !== 'Escape' || dialog.open) return;
  docsMenu.open = false;
  navigation.classList.remove('open');
  menuToggle.setAttribute('aria-expanded', 'false');
});
navigation.addEventListener('click', event => {
  if (!event.target.closest('a')) return;
  navigation.classList.remove('open');
  menuToggle.setAttribute('aria-expanded', 'false');
});
