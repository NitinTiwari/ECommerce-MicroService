using System.IdentityModel.Tokens.Jwt;
using System.Security.Claims;
using System.Text;
using Microsoft.AspNetCore.Identity;
using Microsoft.EntityFrameworkCore;
using Microsoft.IdentityModel.Tokens;
using Shared.Contracts;
using Shared.Contracts.Outbox;
using UserService.Data;
using UserService.Models;

namespace UserService.Endpoints;

/// <summary>Contains the name, email, and password used to create an account.</summary>
public sealed record SignUpRequest(string FullName, string Email, string Password);

/// <summary>Contains the credentials used to sign in.</summary>
public sealed record LoginRequest(string Email, string Password);

/// <summary>Maps account sign-up and login endpoints that issue JWT access tokens.</summary>
public static class AuthEndpoints
{
    /// <summary>Registers public sign-up and login routes.</summary>
    public static void MapAuthEndpoints(this WebApplication app)
    {
        app.MapPost("/api/auth/signup", async (
            SignUpRequest request,
            UserDbContext db,
            IConfiguration configuration,
            IPasswordHasher<User> passwordHasher,
            CancellationToken cancellationToken) =>
        {
            var errors = ValidateSignUp(request);
            if (errors.Count > 0)
                return Results.ValidationProblem(errors);

            var email = request.Email.Trim().ToLowerInvariant();
            var user = await db.Users.SingleOrDefaultAsync(
                candidate => candidate.Email == email,
                cancellationToken);

            if (user is not null && user.PasswordHash is not null)
                return Results.Conflict(new { message = "An account with this email already exists." });

            if (user is null)
            {
                user = new User
                {
                    Id = Guid.NewGuid(),
                    FullName = request.FullName.Trim(),
                    Email = email
                };
                db.Users.Add(user);

                var userCreated = new UserCreatedEvent(
                    Guid.NewGuid(), DateTime.UtcNow, user.Id, user.FullName, user.Email);
                db.OutboxMessages.Add(new OutboxMessage
                {
                    Id = userCreated.EventId,
                    Topic = configuration["Kafka:Topics:UserCreated"] ?? "user-events",
                    Key = user.Id.ToString(),
                    EventType = nameof(UserCreatedEvent),
                    Payload = System.Text.Json.JsonSerializer.Serialize(userCreated),
                    OccurredOnUtc = userCreated.OccurredOnUtc
                });
            }
            else
            {
                user.FullName = request.FullName.Trim();
            }

            user.PasswordHash = passwordHasher.HashPassword(user, request.Password);
            await db.SaveChangesAsync(cancellationToken);

            return Results.Ok(CreateAuthResponse(user, configuration));
        });

        app.MapPost("/api/auth/login", async (
            LoginRequest request,
            UserDbContext db,
            IConfiguration configuration,
            IPasswordHasher<User> passwordHasher,
            CancellationToken cancellationToken) =>
        {
            if (string.IsNullOrWhiteSpace(request.Email) || string.IsNullOrEmpty(request.Password))
                return Results.BadRequest(new { message = "Email and password are required." });

            var email = request.Email.Trim().ToLowerInvariant();
            var user = await db.Users.SingleOrDefaultAsync(
                candidate => candidate.Email == email,
                cancellationToken);

            if (user?.PasswordHash is null || passwordHasher.VerifyHashedPassword(
                    user, user.PasswordHash, request.Password) == PasswordVerificationResult.Failed)
            {
                return Results.Unauthorized();
            }

            return Results.Ok(CreateAuthResponse(user, configuration));
        });
    }

    private static Dictionary<string, string[]> ValidateSignUp(SignUpRequest request)
    {
        var errors = new Dictionary<string, string[]>();

        if (string.IsNullOrWhiteSpace(request.FullName) || request.FullName.Trim().Length > 200)
            errors[nameof(request.FullName)] = ["Name is required and must be at most 200 characters."];

        if (string.IsNullOrWhiteSpace(request.Email) || request.Email.Trim().Length > 320 ||
            !System.Net.Mail.MailAddress.TryCreate(request.Email.Trim(), out _))
            errors[nameof(request.Email)] = ["Enter a valid email address (maximum 320 characters)."];

        if (string.IsNullOrEmpty(request.Password) || request.Password.Length < 8 || request.Password.Length > 128)
            errors[nameof(request.Password)] = ["Password must be between 8 and 128 characters."];

        return errors;
    }

    private static AuthResponse CreateAuthResponse(User user, IConfiguration configuration)
    {
        var expiresAt = DateTime.UtcNow.AddHours(1);
        var claims = new[]
        {
            new Claim(JwtRegisteredClaimNames.Sub, user.Id.ToString()),
            new Claim(JwtRegisteredClaimNames.Name, user.FullName),
            new Claim(JwtRegisteredClaimNames.Email, user.Email)
        };
        var key = new SymmetricSecurityKey(Encoding.UTF8.GetBytes(
            configuration["Jwt:SigningKey"] ?? throw new InvalidOperationException("Jwt:SigningKey is required.")));
        var credentials = new SigningCredentials(key, SecurityAlgorithms.HmacSha256);
        var token = new JwtSecurityToken(
            issuer: configuration["Jwt:Issuer"],
            audience: configuration["Jwt:Audience"],
            claims: claims,
            expires: expiresAt,
            signingCredentials: credentials);

        return new AuthResponse(new JwtSecurityTokenHandler().WriteToken(token), expiresAt,
            new AuthUser(user.Id, user.FullName, user.Email));
    }

    private sealed record AuthResponse(string AccessToken, DateTime ExpiresAtUtc, AuthUser User);
    private sealed record AuthUser(Guid Id, string FullName, string Email);
}
