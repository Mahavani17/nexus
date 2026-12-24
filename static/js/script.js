/* =====================================================================
   CraveCloud — Frontend Application JavaScript
   Connects interactive UI components directly to Flask REST APIs.
   Zero AWS credentials exist in client-side code.
   ===================================================================== */

const CraveCloud = (() => {
  // -------- Utilities --------
  function formatINR(val) {
    const num = Number(val || 0);
    return Number.isInteger(num) ? `₹${num.toLocaleString("en-IN")}` : `₹${num.toLocaleString("en-IN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
  }

  function showToast(message, type = "info", duration = 3400) {
    const container = document.getElementById("toast-container");
    if (!container) return;
    const toast = document.createElement("div");
    toast.className = `toast ${type}`;
    const icon = type === "success" ? "✅" : type === "error" ? "❌" : type === "warning" ? "⚠️" : "🔔";
    toast.innerHTML = `<span>${icon}</span><span>${escapeHtml(message)}</span>`;
    container.appendChild(toast);
    setTimeout(() => {
      toast.style.opacity = "0";
      toast.style.transform = "translateY(8px)";
      setTimeout(() => toast.remove(), 220);
    }, duration);
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  async function api(url, options = {}) {
    const opts = {
      headers: { "Content-Type": "application/json", ...(options.headers || {}) },
      credentials: "same-origin",
      ...options,
    };
    if (opts.body && typeof opts.body !== "string") {
      opts.body = JSON.stringify(opts.body);
    }
    const resp = await fetch(url, opts);
    let data = {};
    try {
      data = await resp.json();
    } catch (_) {
      data = {};
    }
    if (!resp.ok) {
      const err = new Error(data.error || `Request failed (${resp.status})`);
      err.status = resp.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  function updateCartBadges(count) {
    document.querySelectorAll("[data-cart-badge]").forEach((el) => {
      el.textContent = count;
    });
  }

  // -------- Cart Actions --------
  async function addToCart(restaurantId, itemId, qty = 1, replaceCart = false) {
    try {
      const data = await api("/api/cart/items", {
        method: "POST",
        body: { restaurant_id: restaurantId, item_id: itemId, qty, replace_cart: replaceCart },
      });
      updateCartBadges(data.item_count);
      showToast(data.message || "Added to cart!", "success");
      return data;
    } catch (err) {
      if (err.status === 409 && err.data?.code === "DIFFERENT_RESTAURANT") {
        const ok = window.confirm(
          `Your cart has items from ${err.data.current_restaurant}. Clear it and start a new order from ${err.data.new_restaurant}?`
        );
        if (ok) {
          return addToCart(restaurantId, itemId, qty, true);
        }
        return null;
      }
      showToast(err.message, "error");
      return null;
    }
  }

  async function updateCartItemQty(itemId, qty) {
    try {
      const data = await api(`/api/cart/items/${encodeURIComponent(itemId)}`, {
        method: "PUT",
        body: { qty },
      });
      updateCartBadges(data.item_count);
      return data;
    } catch (err) {
      showToast(err.message, "error");
      return null;
    }
  }

  async function clearCart() {
    try {
      const data = await api("/api/cart", { method: "DELETE" });
      updateCartBadges(0);
      showToast("Cart cleared.", "info");
      return data;
    } catch (err) {
      showToast(err.message, "error");
      return null;
    }
  }

  async function applyPromo(code) {
    try {
      const data = await api("/api/cart/promo", {
        method: "POST",
        body: { code },
      });
      showToast(data.message || "Promo updated!", "success");
      return data;
    } catch (err) {
      showToast(err.message, "error");
      return err.data || null;
    }
  }

  // -------- Auth Actions --------
  async function logout() {
    try {
      await api("/api/auth/logout", { method: "POST" });
      showToast("Signed out.", "info");
      setTimeout(() => (window.location.href = "/"), 350);
    } catch (err) {
      showToast(err.message, "error");
    }
  }

  // -------- Orders --------
  async function cancelOrder(orderId) {
    if (!window.confirm(`Cancel order ${orderId}?`)) return;
    try {
      const data = await api(`/api/orders/${encodeURIComponent(orderId)}/cancel`, { method: "POST" });
      showToast(data.message || "Order cancelled.", "warning");
      setTimeout(() => window.location.reload(), 600);
    } catch (err) {
      showToast(err.message, "error");
    }
  }

  async function reorder(orderId) {
    try {
      const data = await api(`/api/orders/${encodeURIComponent(orderId)}/reorder`, { method: "POST" });
      updateCartBadges(data.item_count);
      showToast(data.message || "Items added to cart!", "success");
      setTimeout(() => (window.location.href = "/cart"), 450);
    } catch (err) {
      showToast(err.message, "error");
    }
  }

  // -------- Modal Helpers --------
  function openModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.add("open");
  }

  function closeModal(id) {
    const el = document.getElementById(id);
    if (el) el.classList.remove("open");
  }

  // -------- Copy promo code --------
  function copyCode(code) {
    if (navigator.clipboard) {
      navigator.clipboard.writeText(code).catch(() => {});
    }
    showToast(`Promo code ${code} copied! Apply it in your cart.`, "success");
  }

  // -------- Mobile Nav + Global Modal Close --------
  document.addEventListener("DOMContentLoaded", () => {
    const toggle = document.getElementById("mobile-menu-toggle");
    const links = document.getElementById("nav-links");
    if (toggle && links) {
      toggle.addEventListener("click", () => links.classList.toggle("open"));
    }

    document.querySelectorAll(".modal-backdrop").forEach((backdrop) => {
      backdrop.addEventListener("click", (e) => {
        if (e.target === backdrop) backdrop.classList.remove("open");
      });
    });

    // Global tab switching
    document.querySelectorAll("[data-tab-target]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const group = btn.closest("[data-tab-group]") || document;
        const target = btn.getAttribute("data-tab-target");
        group.querySelectorAll("[data-tab-target]").forEach((b) => b.classList.remove("active"));
        group.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
        btn.classList.add("active");
        const panel = document.getElementById(target);
        if (panel) panel.classList.add("active");
      });
    });

    // Sync cart badge silently on load
    api("/api/cart").then((c) => updateCartBadges(c.item_count || 0)).catch(() => {});
  });

  return {
    api,
    formatINR,
    escapeHtml,
    showToast,
    updateCartBadges,
    addToCart,
    updateCartItemQty,
    clearCart,
    applyPromo,
    logout,
    cancelOrder,
    reorder,
    openModal,
    closeModal,
    copyCode,
  };
})();
