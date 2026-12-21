using BenchmarkDotNet.Running;

namespace Beskar.Leases.Benchmarks;

public static class Program
{
   public static void Main(string[] args)
      => BenchmarkSwitcher.FromAssembly(typeof(Program).Assembly).Run(args);
}
