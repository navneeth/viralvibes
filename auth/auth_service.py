"""
OAuth initialization and authentication service.
Handles Google OAuth setup, user storage, and avatar management.
Integrates with Supabase users and auth_providers tables.
"""

import logging
import os
from datetime import datetime, timezone

import requests
from fasthtml.common import RedirectResponse
from fasthtml.oauth import GoogleAppClient, OAuth

from db import _db_execute, _db_execute_readonly
from db import is_admin as _db_is_admin

logger = logging.getLogger(__name__)


# =============================================================================
# AUTH SKIP PATTERNS - Centralized for consistency
# =============================================================================
# FastHTML Beforeware uses re.fullmatch() against the URL path, without query parameters.
# Directory exemptions need complete patterns such as r'/static/.*'; a prefix alone
# does not exempt its child routes. Use exact strings for individual page routes.
# See canonical pattern: adv_app.py and quickstart docs.
# NOTE: Patterns are centralized here so that both ViralVibesAuth and the
# Beforeware in main.py share a single source of truth for auth-skipped routes.
AUTH_SKIP_ROUTE_PATTERNS: list[str] = [
    # Static asset patterns (regex) — covers all files in these dirs
    r"/favicon\.ico",
    r"/static/.*",
    r"/css/.*",
    r"/js/.*",
    r"/assets/.*",
    r".*\.css",
    r".*\.js",
    r".*\.(ico|gif|jpg|jpeg|webm|png|svg|webp|woff|woff2|ttf|otf)",
    # Public page routes (exact strings)
    "/",
    "/login",
    "/signup",
    "/redirect",
    "/validate/url",
    "/validate/preview",
    "/validate/full",
    "/newsletter",
    "/debug/supabase",
    "/avatar",
    "/api/admin/creator-history/import",
    # Browse routes — guests can explore without signing in.
    # Persistence (save/export) is soft-gated per-action, not at route level.
    "/creators",
    "/creators/search-suggest",
    r"/creators/top(?:/[^/]+)?/?",
    r"/rankings/[^/]+/[^/]+(?:/more)?/?",
    r"/blog(?:/[^/]+)?/?",
    r"/alternatives/?",
    r"/vs/(?:social-blade|modash|hypeauditor|channel-crawler)/?",
    r"/rss\.xml",
    r"/creator/.*",
    # Canonical handle URLs were introduced to make creator profiles indexable.
    # Without a matching exemption, OAuth returns login content before the profile
    # renderer and its SEO tags, so anonymous visitors and Googlebot cannot see them.
    # This legacy rule assumed prefix matching: under re.fullmatch(), it exempts
    # neither /creators/@handle nor /creators/@handle/blueprint.
    # Keep access unchanged until the public-profile cohort is decided; do not
    # broaden this rule to the entire creator population as part of the hub fix.
    r"/creators/@",
    "/lists",
    r"/lists/.*",
    "/sponsor-rates",
    "/analysis",
    "/about",
    "/contact",
    "/terms",
    "/privacy",
    "/pricing",
    "/methodology",
    "/tools",
    "/tools/youtube-monetization-checker",
    "/tools/youtube-monetization-checker/status",
    r"/webhook/?",
    # Billing routes — auth is checked inside each handler
    "/billing/checkout",
    "/billing/success",
    "/billing/portal",
    # SEO / crawler routes — must be accessible without session
    "/sitemap.xml",
    "/robots.txt",
]


class ViralVibesAuth(OAuth):
    """Custom OAuth handler for ViralVibes"""

    def __init__(self, app, client, supabase_client=None, skip=None):
        # ✅ Pass skip to parent OAuth class
        super().__init__(app, client, skip=skip or [])
        self.supabase_client = supabase_client

    def _download_avatar(self, avatar_url: str) -> bytes:
        """
        Download and process user avatar from Google.

        Args:
            avatar_url: URL to the avatar image

        Returns:
            Avatar image bytes or None if download fails
        """
        if not avatar_url:
            return None

        try:
            # Fix Google avatar URL for better compatibility
            if "googleusercontent.com" in avatar_url and "=" in avatar_url:
                base_url = avatar_url.split("=")[0]
                avatar_url = f"{base_url}=s256"  # Request 256x256 size

            response = requests.get(avatar_url, timeout=10)
            if response.status_code == 200:
                logger.info(f"✅ Avatar downloaded successfully from {avatar_url}")
                return response.content
            else:
                logger.warning(f"⚠️  Avatar download failed: HTTP {response.status_code}")
                return None

        except Exception as e:
            logger.warning(f"⚠️  Avatar download error: {e}")
            return None

    def get_auth(self, info, ident, session, state):
        """
        Handle successful Google authentication.

        Stores user info in users table, auth provider in auth_providers table,
        and avatar as blob in storage. Also updates session with user data.

        Args:
            info: User info from Google OAuth (contains token info)
            ident: User identifier from Google
            session: FastHTML session dict
            state: State parameter from OAuth flow
        """
        # Extract user info from Google
        email = info.email or ""
        name = info.name or "User"
        given_name = getattr(info, "given_name", name.split()[0])
        picture_url = getattr(info, "picture", None)
        email_verified = getattr(info, "email_verified", False)

        # Extract OAuth tokens (these come from the OAuth flow)
        access_token = getattr(info, "access_token", None)
        refresh_token = getattr(info, "refresh_token", None)
        token_expires_at = getattr(info, "expires_at", None)

        logger.info(f"✅ User authenticated: {email} (verified: {email_verified})")

        # Only proceed if email is verified
        if not email_verified:
            logger.warning(f"⚠️  Email not verified for {email}")
            return RedirectResponse("/login?error=email_not_verified", status_code=303)

        login_at = datetime.now(timezone.utc).isoformat()

        # Download avatar as blob
        avatar_data = None
        if picture_url:
            avatar_data = self._download_avatar(picture_url)

        # Store user in Supabase
        user_id = None
        avatar_uploaded = False  # Track successful upload, not just download

        if self.supabase_client:
            try:
                # 1. Check if user already exists
                existing_user = self._get_user_by_email(email)

                if existing_user:
                    user_id = existing_user["id"]
                    # Update existing user - only update fields that exist in schema
                    user_data = {
                        "name": name,
                        "email_verified": email_verified,
                        "avatar_url": picture_url,
                        "last_login_at": login_at,
                    }

                    _db_execute(
                        lambda: (
                            self.supabase_client.table("users")
                            .update(user_data)
                            .eq("id", user_id)
                            .or_(f"last_login_at.is.null,last_login_at.lt.{login_at}")
                            .execute()
                        )
                    )
                    logger.info(f"✅ Updated existing user {email}")
                else:
                    # Create new user - only insert fields that exist in schema
                    user_data = {
                        "email": email,
                        "name": name,
                        "email_verified": email_verified,
                        "avatar_url": picture_url,
                        "last_login_at": login_at,
                    }

                    user_response = _db_execute(
                        lambda: self.supabase_client.table("users").insert(user_data).execute()
                    )
                    if user_response.data:
                        user_id = user_response.data[0]["id"]
                        logger.info(f"✅ Created new user {email} with ID {user_id}")

                # 2. Upload avatar blob to storage if available
                if avatar_data and user_id:
                    try:
                        avatar_path = f"avatars/{user_id}/avatar.jpg"
                        self.supabase_client.storage.from_("users").upload(avatar_path, avatar_data)
                        logger.info(f"✅ Uploaded avatar for user {email}")
                        avatar_uploaded = True  # ✅ ONLY set true if upload succeeds
                    except Exception as e:
                        logger.warning(f"⚠️  Failed to upload avatar: {e}")
                        avatar_uploaded = False  # ✅ Track failure explicitly

                # 3. Store or update auth provider info
                if user_id and access_token:
                    # Build auth data with only non-None values
                    auth_provider_data = {
                        "user_id": user_id,
                        "provider": "google",
                        "provider_user_id": ident,
                        "provider_email": email,
                        "access_token": access_token,
                    }

                    # Only include optional fields if present
                    if refresh_token:
                        auth_provider_data["refresh_token"] = refresh_token
                    if token_expires_at:
                        auth_provider_data["token_expires_at"] = token_expires_at

                    _db_execute(
                        lambda: (
                            self.supabase_client.table("auth_providers")
                            .upsert(auth_provider_data, on_conflict="user_id,provider")
                            .execute()
                        )
                    )

                    logger.info(f"✅ Stored auth provider info for {email}")
                elif user_id and not access_token:
                    logger.warning(
                        f"⚠️  OAuth callback missing access_token for {email}, skipping auth_providers upsert"
                    )

            except Exception as e:
                logger.error(f"❌ Failed to store user {email}: {e}")
                # Don't fail auth if storage fails - user can still proceed

        # ✅ Store user info in session for quick access
        if user_id:
            session["user_id"] = user_id
            session["user_email"] = email
            session["user_name"] = name
            session["user_given_name"] = given_name
            session["avatar_url"] = picture_url  # ✅ Store Google avatar URL for navbar
            session["is_admin"] = _db_is_admin(user_id)  # cached once at login

            # ⚠️ Security: Do NOT store OAuth tokens in session/cookies
            # Tokens are stored securely in auth_providers table
            # When needed (e.g., /revoke), fetch from database using user_id

            logger.info(
                f"✅ Stored session data for user {email} | user_id={user_id} | is_admin={session.get('is_admin')}"
            )

        # ✅ SMART REDIRECT LOGIC

        # 1. Check if user was trying to analyze a playlist
        intended_playlist_url = session.get("intended_playlist_url")
        if intended_playlist_url and session.get("user_id"):
            logger.info(f"User logged in to analyze playlist, redirecting to /analysis")
            return RedirectResponse("/analysis", status_code=303)

        # 2. Check if there's a stored intended destination
        intended_url = session.get("intended_url")
        if intended_url and intended_url != "/login":
            session.pop("intended_url", None)  # Remove after using
            logger.info(f"Redirecting to intended URL: {intended_url}")
            return RedirectResponse(intended_url, status_code=303)

        # 3. If user logged in from /login route, redirect to homepage
        if state and state.endswith("/login"):
            logger.info("Login from /login route, redirecting to homepage")
            return RedirectResponse("/", status_code=303)

        # 4. Otherwise use state parameter (current page) or default to homepage
        redirect_url = state if state else "/"
        logger.info(f"Redirecting to: {redirect_url}")
        return RedirectResponse(redirect_url, status_code=303)

    def logout(self, session):
        """
        Handle logout.
        Clears session and redirects to homepage.
        """
        logger.info("User logged out")

        # Clear all user-related session data
        session_keys_to_clear = [
            "auth",
            "intended_url",
            "intended_playlist_url",
            "login_context",
            "access_token",
            "refresh_token",
            "user_id",
            "user_email",
            "user_name",
            "user_given_name",
            "user_has_avatar",
            "last_login_at",
            "is_admin",
        ]

        for key in session_keys_to_clear:
            session.pop(key, None)

        # ✅ Always redirect to homepage after logout
        return RedirectResponse("/", status_code=303)

    def _get_user_by_email(self, email: str) -> dict:
        """
        Fetch user from Supabase by email.

        Args:
            email: User email

        Returns:
            User dict or None
        """
        if not self.supabase_client:
            return None

        try:
            response = _db_execute_readonly(
                lambda: (
                    self.supabase_client.table("users")
                    .select("*")
                    .eq("email", email)
                    .single()
                    .execute()
                )
            )
            return response.data if response.data else None
        except Exception as e:
            logger.debug(f"User {email} not found in database (first login)")
            return None

    def _get_auth_provider(self, user_id: str, provider: str = "google") -> dict:
        """
        Fetch auth provider info for a user.

        Args:
            user_id: User ID from users table
            provider: OAuth provider (default: "google")

        Returns:
            Auth provider dict or None
        """
        if not self.supabase_client:
            return None

        try:
            response = _db_execute_readonly(
                lambda: (
                    self.supabase_client.table("auth_providers")
                    .select("*")
                    .eq("user_id", user_id)
                    .eq("provider", provider)
                    .single()
                    .execute()
                )
            )
            return response.data if response.data else None
        except Exception as e:
            logger.debug(f"Auth provider not found for user {user_id}: {e}")
            return None


def get_user_by_email(supabase_client, email: str) -> dict:
    """
    Fetch user from Supabase by email.
    Helper function for use outside of Auth class.

    Args:
        supabase_client: Supabase client instance
        email: User email

    Returns:
        User dict or None
    """
    if not supabase_client:
        return None

    try:
        response = _db_execute_readonly(
            lambda: supabase_client.table("users").select("*").eq("email", email).single().execute()
        )
        return response.data if response.data else None
    except Exception as e:
        logger.debug(f"Failed to fetch user {email}: {e}")
        return None


def get_auth_provider(supabase_client, user_id: str, provider: str = "google") -> dict:
    """
    Fetch auth provider info for a user.
    Helper function for use outside of Auth class.

    Args:
        supabase_client: Supabase client instance
        user_id: User ID from users table
        provider: OAuth provider (default: "google")

    Returns:
        Auth provider dict or None
    """
    if not supabase_client:
        return None

    try:
        response = _db_execute_readonly(
            lambda: (
                supabase_client.table("auth_providers")
                .select("*")
                .eq("user_id", user_id)
                .eq("provider", provider)
                .single()
                .execute()
            )
        )
        return response.data if response.data else None
    except Exception as e:
        logger.debug(f"Failed to fetch auth provider for user {user_id}: {e}")
        return None


def init_google_oauth(app, supabase_client=None):
    """
    Initialize Google OAuth.

    Args:
        app: FastHTML app instance
        supabase_client: Optional Supabase client

    Returns:
        (google_client, oauth_instance) tuple or (None, None)
    """
    client_id = os.getenv("GOOGLE_AUTH_CLIENT_ID")
    client_secret = os.getenv("GOOGLE_AUTH_CLIENT_SECRET")

    if not client_id or not client_secret:
        logger.warning("⚠️  Google OAuth not configured - credentials missing")
        return None, None

    try:
        google_client = GoogleAppClient(client_id, client_secret)

        # Use centralized skip patterns (shared with Beforeware in main.py)
        oauth = ViralVibesAuth(app, google_client, supabase_client, skip=AUTH_SKIP_ROUTE_PATTERNS)

        logger.info(
            f"✅ Google OAuth initialized successfully with {len(AUTH_SKIP_ROUTE_PATTERNS)} public routes"
        )
        return google_client, oauth

    except Exception as e:
        logger.error(f"❌ Failed to initialize OAuth: {e}")
        return None, None
