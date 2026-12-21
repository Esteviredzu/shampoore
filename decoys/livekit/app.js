(function () {
  'use strict';

  var year = document.getElementById('year');
  if (year) year.textContent = String(new Date().getFullYear());

  var tabs = Array.prototype.slice.call(document.querySelectorAll('.tab'));
  var forms = Array.prototype.slice.call(document.querySelectorAll('.form'));
  var error = document.getElementById('form-error');

  function show(panel) {
    tabs.forEach(function (tab) {
      var active = tab.getAttribute('data-panel') === panel;
      tab.classList.toggle('is-active', active);
      tab.setAttribute('aria-selected', active ? 'true' : 'false');
    });
    forms.forEach(function (form) {
      form.classList.toggle('is-hidden', form.getAttribute('data-panel') !== panel);
    });
    if (error) error.hidden = true;
  }

  tabs.forEach(function (tab) {
    tab.addEventListener('click', function () {
      show(tab.getAttribute('data-panel'));
    });
  });

  forms.forEach(function (form) {
    form.addEventListener('submit', function (event) {
      event.preventDefault();
      if (error) error.hidden = false;
    });
  });

  show('meeting');
})();
