(function () {
  'use strict';

  var $ = function (s, c) { return (c || document).querySelector(s); };
  var $$ = function (s, c) { return Array.prototype.slice.call((c || document).querySelectorAll(s)); };

  /* ---------- year ---------- */

  var year = $('#year');
  if (year) year.textContent = new Date().getFullYear();

  /* ---------- shared fake submit ---------- */

  function hex4() {
    return ('0000' + Math.floor(Math.random() * 65536).toString(16).toUpperCase()).slice(-4);
  }

  function showError(config, message, ref) {
    if (!config.error) return;
    config.error.hidden = false;
    config.error.classList.remove('is-shaking');
    void config.error.offsetWidth;
    config.error.classList.add('is-shaking');
    if (config.errorText) config.errorText.textContent = message;
    if (config.errorRef) config.errorRef.textContent = ref || '';
  }

  function hideError(config) {
    if (!config.error) return;
    config.error.hidden = true;
    config.error.classList.remove('is-shaking');
  }

  function fakeSubmit(form, config) {
    if (form.dataset.busy === '1') return;

    var inputs = $$('input', form);
    var missing = inputs.filter(function (i) { return !i.value.trim(); });

    if (missing.length) {
      missing.forEach(function (i) { i.classList.add('is-invalid'); });
      missing[0].focus();
      showError(config, config.emptyMessage || 'Fill in the required fields.');
      return;
    }

    hideError(config);
    inputs.forEach(function (i) { i.classList.remove('is-invalid'); });

    var btn = form.querySelector('button[type="submit"]');
    var label = btn.querySelector('.btn-label');
    var original = label.textContent;

    form.dataset.busy = '1';
    btn.classList.add('is-loading');
    btn.disabled = true;
    label.textContent = config.loadingLabel || 'Working';

    window.setTimeout(function () {
      form.dataset.busy = '';
      btn.classList.remove('is-loading');
      btn.disabled = false;
      label.textContent = original;

      inputs.forEach(function (i) { i.classList.add('is-invalid'); });
      showError(config, config.errorMessage, 'Reference: KC-' + hex4() + '-' + hex4());
    }, config.delay || 1200);
  }

  /* ---------- join form ---------- */

  var joinForm = $('#join-form');
  if (joinForm) {
    var joinConfig = {
      error: $('#join-error'),
      errorText: $('#join-error-text'),
      errorRef: $('#join-error-ref'),
      loadingLabel: 'Connecting',
      emptyMessage: 'Enter the meeting ID from your calendar invitation.',
      errorMessage: 'The meeting ID is invalid or the host has not started the meeting.',
      delay: 1200
    };

    joinForm.addEventListener('submit', function (e) {
      e.preventDefault();
      fakeSubmit(joinForm, joinConfig);
    });

    $$('input', joinForm).forEach(function (input) {
      input.addEventListener('input', function () {
        input.classList.remove('is-invalid');
        hideError(joinConfig);
      });
    });
  }

  /* ---------- sign in modal ---------- */

  var modal = $('#signin-modal');
  var openBtn = $('[data-open-signin]');
  var closeEls = $$('[data-close]');

  function resetSignin() {
    var form = $('#signin-form');
    if (form) {
      form.dataset.busy = '';
      $$('input', form).forEach(function (i) { i.classList.remove('is-invalid'); });
      var btn = form.querySelector('button[type="submit"]');
      if (btn) {
        btn.classList.remove('is-loading');
        btn.disabled = false;
        var label = btn.querySelector('.btn-label');
        if (label) label.textContent = 'Sign in';
      }
    }
    hideError({
      error: $('#signin-error')
    });
  }

  function openModal() {
    if (!modal) return;
    modal.hidden = false;
    document.body.style.overflow = 'hidden';
    window.setTimeout(function () {
      var input = modal.querySelector('input');
      if (input) input.focus();
    }, 40);
  }

  function closeModal() {
    if (!modal) return;
    modal.hidden = true;
    document.body.style.overflow = '';
    resetSignin();
  }

  if (openBtn) openBtn.addEventListener('click', openModal);
  closeEls.forEach(function (el) { el.addEventListener('click', closeModal); });

  if (modal) {
    modal.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') closeModal();
    });
  }

  /* ---------- sign in form ---------- */

  var signinForm = $('#signin-form');
  if (signinForm) {
    var signinConfig = {
      error: $('#signin-error'),
      errorText: $('#signin-error-text'),
      errorRef: $('#signin-error-ref'),
      loadingLabel: 'Signing in',
      emptyMessage: 'Enter your work email and password.',
      errorMessage: 'We couldn\u2019t verify those credentials. Access is limited to accounts provisioned by your administrator.',
      delay: 1200
    };

    signinForm.addEventListener('submit', function (e) {
      e.preventDefault();
      fakeSubmit(signinForm, signinConfig);
    });

    $$('input', signinForm).forEach(function (input) {
      input.addEventListener('input', function () {
        input.classList.remove('is-invalid');
        hideError(signinConfig);
      });
    });
  }
})();