(() => {
  const apiBase = window.dashboardConfig?.apiBaseUrl || "http://localhost:5111";
  const loginForm = document.getElementById("login-form");
  const signupForm = document.getElementById("signup-form");
  const title = document.getElementById("auth-title");
  const description = document.getElementById("auth-description");
  const message = document.getElementById("auth-message");
  const switchText = document.getElementById("auth-switch-text");
  const switchButton = document.getElementById("auth-switch-button");

  function showMessage(text, isError = false) {
    message.textContent = text;
    message.classList.toggle("error", isError);
  }

  function showLogin() {
    loginForm.hidden = false;
    signupForm.hidden = true;
    title.textContent = "Welcome back";
    description.textContent = "Sign in to continue to your commerce dashboard.";
    switchText.textContent = "New customer?";
    switchButton.textContent = "Create an account";
    showMessage("");
  }

  function showSignup() {
    loginForm.hidden = true;
    signupForm.hidden = false;
    title.textContent = "Create your account";
    description.textContent = "Sign up to access the commerce dashboard.";
    switchText.textContent = "Already registered?";
    switchButton.textContent = "Sign in";
    showMessage("");
  }

  async function submitAuth(form, path) {
    const button = form.querySelector("button[type=submit]");
    button.disabled = true;
    showMessage("Please wait...");

    try {
      const values = Object.fromEntries(new FormData(form));
      const response = await fetch(`${apiBase}/api/auth/${path}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(values)
      });
      const result = await response.json();
      if (!response.ok) {
        const details = result.errors
          ? Object.values(result.errors).flat().join(" ")
          : result.message || "Unable to sign in. Check your details and try again.";
        throw new Error(details);
      }

      sessionStorage.setItem("accessToken", result.accessToken);
      sessionStorage.setItem("currentUser", JSON.stringify(result.user));
      location.replace("/");
    } catch (error) {
      showMessage(error.message, true);
    } finally {
      button.disabled = false;
    }
  }

  switchButton.addEventListener("click", () => {
    if (loginForm.hidden) showLogin();
    else showSignup();
  });

  loginForm.addEventListener("submit", (event) => {
    event.preventDefault();
    submitAuth(loginForm, "login");
  });

  signupForm.addEventListener("submit", (event) => {
    event.preventDefault();
    submitAuth(signupForm, "signup");
  });
})();
