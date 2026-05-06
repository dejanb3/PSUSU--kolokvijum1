namespace Kolokvijum1;

public class JobHandle
{
    public Guid Id { get; set; }
    public Task<int> Result { get; set; } = null!; //Da nismo stavili null!, dobili bismo warning jer property nema default vrednost
}
