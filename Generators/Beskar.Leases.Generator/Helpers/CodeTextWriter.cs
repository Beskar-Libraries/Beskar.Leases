using System;
using System.Text;
using Microsoft.CodeAnalysis.Text;

namespace Beskar.Leases.Generator.Helpers;

internal ref struct CodeTextWriter : IDisposable
{
   private TextWriterIndentSlim _inner;

   public CodeTextWriter(Span<char> initialBuffer)
   {
      _inner = new TextWriterIndentSlim(initialBuffer);
   }

   public void WriteLine() => _inner.WriteLine();

   public void WriteLine(string text) => _inner.WriteLine(text.AsSpan());

   public void OpenBlock() => _inner.OpenBlock();

   public void CloseBlock() => _inner.CloseBlock();

   public void IncreaseIndent() => _inner.IncreaseIndent();

   public void DecreaseIndent() => _inner.DecreaseIndent();

   public readonly SourceText ToSourceText()
      => SourceText.From(_inner.ToString(), Encoding.UTF8);

   public void Dispose() => _inner.Dispose();
}
