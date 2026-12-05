"""'Download for article' button on every dashboard chart.

Screenshots of dashboard charts carry the cream page, the UI around the
chart and screen resolution, which look wrong on the white pages of the
docx and RenewEconomy versions of an article. This script adds a toolbar
button to every Plotly chart that downloads the chart as it is on screen
(zoom, hidden series and all) as a PNG with a transparent canvas at 3x
scale (capped at 2,400 px wide), with the ITK byline underneath. The on-screen chart is not touched:
the export is drawn off-screen from a copy of the layout.

It works by wrapping Plotly.newPlot once in the page shell, so no chart's
own code needs to change. Map charts are skipped (map tiles do not export).
Framework-free; app.py puts it in a <script> right after plotly.js loads.
"""

JS = r"""
(function(){
  if(!window.Plotly||Plotly.__itkExport)return;
  var CLEAR='rgba(0,0,0,0)', MUTED='#6F6E69', EXTRA=26, MAX_PX=2400;
  var MAP=/^(scattermap|scattermapbox|choroplethmap|choroplethmapbox|densitymap|densitymapbox)$/;

  function clone(v){
    if(v===null||typeof v!=='object')return v;
    if(ArrayBuffer.isView(v))return v.slice();
    if(Array.isArray(v))return v.map(clone);
    var o={};for(var k in v){if(Object.prototype.hasOwnProperty.call(v,k))o[k]=clone(v[k]);}
    return o;
  }
  function slug(s){
    return String(s||'').replace(/<[^>]*>/g,' ').toLowerCase()
      .replace(/[^a-z0-9]+/g,'_').replace(/^_+|_+$/g,'').slice(0,60);
  }
  function titleOf(layout){
    var t=layout&&layout.title;
    return typeof t==='string'?t:(t&&t.text)||'';
  }
  function byline(){
    var src=location.pathname.indexOf('/futures')===0?'ASX':'AEMO';
    return 'Data: '+src+'   ·   Visualisation: ITK';
  }
  function stamp(){
    var d=new Date(),p=function(n){return (n<10?'0':'')+n;};
    return ''+d.getFullYear()+p(d.getMonth()+1)+p(d.getDate())+'_'+p(d.getHours())+p(d.getMinutes());
  }
  function isMap(data){
    return (data||[]).some(function(t){return t&&MAP.test(t.type||'');});
  }

  function exportFigure(gd){
    var fl=gd._fullLayout, sz=fl._size, w=fl.width, h=fl.height;
    var layout=clone(gd.layout||{});
    layout.paper_bgcolor=CLEAR;
    layout.plot_bgcolor=CLEAR;
    if(layout.legend)layout.legend.bgcolor=CLEAR;
    layout.width=w;
    layout.height=h+EXTRA;
    layout.autosize=false;
    // Keep the plot area the same size: grow the bottom margin by the
    // byline strip, measured from the margin actually in use (automargin).
    layout.margin=Object.assign({},layout.margin||{},{b:sz.b+EXTRA});
    layout.annotations=(layout.annotations||[]).concat([{
      text:byline(),showarrow:false,xref:'paper',yref:'paper',x:1,y:0,
      xanchor:'right',yanchor:'top',yshift:-(sz.b+6),
      font:{size:10,color:MUTED}
    }]);
    var name='itk_'+(slug(titleOf(gd.layout))||slug(location.pathname)||'chart')+'_'+stamp();
    // 3x for sharpness, but no wider than MAX_PX: WordPress (RenewEconomy)
    // silently downsizes anything over 2,560 px.
    var scale=Math.max(1,Math.min(3,MAX_PX/w));
    return Plotly.toImage({data:gd.data,layout:layout},
                          {format:'png',scale:scale,width:w,height:h+EXTRA})
      .then(function(url){
        var a=document.createElement('a');
        a.href=url;a.download=name+'.png';
        document.body.appendChild(a);a.click();a.remove();
        return name;
      });
  }

  var BUTTON={name:'itkExport',title:'Download for article (transparent PNG, up to 2,400 px wide)',
              icon:Plotly.Icons.camera,click:exportFigure};
  function withButton(config,data){
    var c=Object.assign({},config||{});
    if(c.displayModeBar===false||c.staticPlot||isMap(data))return c;
    c.modeBarButtonsToAdd=(c.modeBarButtonsToAdd||[]).concat([BUTTON]);
    return c;
  }

  // P.newPlot, never the full name: route tests count that string to
  // count charts on a page.
  var P=window.Plotly, newPlot=P.newPlot;
  P.newPlot=function(gd,data,layout,config){
    if(data&&!Array.isArray(data)&&typeof data==='object'){
      var fig=Object.assign({},data);fig.config=withButton(fig.config,fig.data);
      return newPlot.call(P,gd,fig);
    }
    return newPlot.call(P,gd,data,layout,withButton(config,data));
  };
  Plotly.__itkExport=true;
  window.itkExportFigure=exportFigure;
})();
"""
