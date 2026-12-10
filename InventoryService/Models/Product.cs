using System.ComponentModel.DataAnnotations;

namespace InventoryService.Models;

/// <summary>Represents a product and the quantity currently available for orders.</summary>
public class Product
{
    public Guid Id { get; set; }
    public string Name { get; set; } = string.Empty;
    public decimal UnitPrice { get; set; }
    public int AvailableStock { get; set; }

    [Timestamp]
    public byte[] RowVersion { get; set; } = Array.Empty<byte>();
}
